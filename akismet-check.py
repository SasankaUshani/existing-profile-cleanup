import pyodbc
import requests
import json
import time
import logging
import os
import csv
import math

try:
    from config import (
        ODBC_CONNECTION_STRING,
        BLOG_URL,
        AKISMET_API_KEY,
        AKISMET_ENDPOINT,
        BATCH_SIZE,
        TEST_BATCH_SIZE,
        CONSECUTIVE_FAILURE_THRESHOLD,
        DRY_RUN
    )
except ModuleNotFoundError:
    print("Error: config.py file not found in the current directory.")
    exit(1)
except ImportError as e:
    print(f"Error: One or more variables missing in config.py → {e}")
    exit(1)

# === FILE PATHS ===
failed_log = 'failed_records.json'
progress_log = 'progress.json'
output_csv = 'user_spam_results.csv'

# === LOGGING ===
logging.basicConfig(filename='spam_check.log', level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# === GLOBAL STATE ===
consecutive_failures = 0
num_failures = 0
total_users = 0
spam_count = 0
not_spam_count = 0
akismet_api_calls = 0


def get_progress():
    if os.path.exists(progress_log):
        with open(progress_log, 'r') as f:
            return json.load(f)
    return {'last_user_id': 0, 'current_batch': 1, 'total_processed': 0, 'akismet_api_calls': 0}


def save_progress(last_user_id, current_batch=None, total_processed=None):
    global akismet_api_calls
    progress = get_progress()
    progress['last_user_id'] = last_user_id
    if current_batch is not None:
        progress['current_batch'] = current_batch
    if total_processed is not None:
        progress['total_processed'] = total_processed
    progress['akismet_api_calls'] = akismet_api_calls    
    with open(progress_log, 'w') as f:
        json.dump(progress, f)


def log_failure(user_id, reason):
    if os.path.exists(failed_log):
        with open(failed_log, 'r') as f:
            failures = json.load(f)
    else:
        failures = []
    failures.append({'user_id': user_id, 'reason': reason})
    with open(failed_log, 'w') as f:
        json.dump(failures, f, indent=2)


def write_csv_header_if_needed():
    if not os.path.exists(output_csv):
        with open(output_csv, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['user_id', 'user_name', 'is_admin', 'email', 'spam_status'])


def append_to_csv(user, spam_status):
    with open(output_csv, mode='a', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow([
            user['user_id'],
            user['user_name'],
            user['is_admin'],
            user['email'],
            spam_status
        ])


def build_akismet_payload(user):
    content = " ".join(filter(None, [
        user.get('signature'),
        user.get('profile_biography'),
        user.get('profile_location')
    ]))
    payload = {
        "blog": BLOG_URL,
        "comment_type": "profile update",
        "comment_author": user['user_name'],
        "comment_author_email": user['email'],
        "comment_content": content,
        "comment_context": "['profile update']",
        "key": AKISMET_API_KEY,
    }
    # In dry run, mark as test for Akismet
    if DRY_RUN:
        payload['is_test'] = 'true'
    return payload


def akismet_check(user):
    global akismet_api_calls

    # if not any([
    #     user.get('profile_location'),
    #     user.get('profile_biography'),
    #     user.get('signature')
    # ]):
    #     logging.info(f"user_id {user['user_id']} skipped Akismet (all fields empty)")
    #     return 'skip'

    try:
        payload = build_akismet_payload(user)
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        response = requests.post(AKISMET_ENDPOINT, data=payload, headers=headers, timeout=10)
        akismet_api_calls += 1
        time.sleep(0.2)

        debug_help = response.headers.get("X-akismet-debug-help")
        pro_tip = response.headers.get("X-akismet-pro-tip")
        recheck_after = response.headers.get("X-akismet-recheck-after")

        if debug_help:
            logging.warning(f"user_id {user['user_id']} - Akismet debug help: {debug_help}")
        if pro_tip:
            logging.info(f"user_id {user['user_id']} - Akismet pro-tip: {pro_tip}")
        if recheck_after:
            logging.info(f"user_id {user['user_id']} - Akismet recheck-after: {recheck_after}")

        if response.status_code == 200:
            result = response.text.strip().lower()
            if result == 'true':
                logging.info(f"SPAM detected - user_id: {user['user_id']}, payload: {json.dumps(payload)}")
                return 'spam'
            elif result == 'false':
                logging.info(f"No Spam detected - user_id: {user['user_id']}")
                return 'not_spam'
            else:
                logging.warning(f"Unexpected Akismet response for user_id: {user['user_id']}, response: {result}")
                return 'error'
        else:
            raise Exception(f"Error from Akismet for user_id {user['user_id']}: {response.status_code} - {response.text}")

    except Exception as e:
        status = getattr(response, 'status_code', 'Unknown')
        logging.error(f"Exception during Akismet check for user_id {user['user_id']}: HTTP {status} - {e}")
        return 'error'


def get_total_users(cursor):
    try:
        cursor.execute("""
            SELECT COUNT(*)
            FROM [user]
            WHERE profile_biography IS NOT NULL
            AND LTRIM(RTRIM(profile_biography)) <> ''
        """)
        return cursor.fetchone()[0]
    except Exception as e:
        logging.critical(f"Error fetching total users: {e}")
        raise


def process_batch(cursor, last_user_id, current_batch, total_batches):
    global consecutive_failures, total_users, spam_count, not_spam_count, num_failures
    logging.info(f"last_user_id -{last_user_id}")
    # Use smaller batch for dry run
    batch_limit = TEST_BATCH_SIZE if DRY_RUN else BATCH_SIZE
    query = f"""
        SELECT TOP ({batch_limit})
            [user_id], [user_name], [is_admin],
            [email], [signature], [profile_location], [profile_biography]
        FROM [user]
        WHERE user_id < ?
        AND profile_biography IS NOT NULL
        AND LTRIM(RTRIM(profile_biography)) <> ''
        ORDER BY user_id DESC
    """
    try:
        cursor.execute(query, (last_user_id,))
        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchall()
    except Exception as e:
        logging.critical(f"Error fetching batch from database: {e}")
        raise

    if not rows:
        return None

    for idx, row in enumerate(rows, start=1):
        user = dict(zip(columns, row))
        user_id = user['user_id']
        print(f"Processing user record: {idx}/{len(rows)} | batch {current_batch} of {total_batches}", end='\r')
        try:
            result = akismet_check(user)
            if result == 'not_spam':
                spam_status = 'No Spam Found'
                not_spam_count += 1
                consecutive_failures = 0
            elif result == 'spam':
                spam_status = 'Spam Found'
                spam_count += 1
                consecutive_failures = 0
            else:
                spam_status = 'Error'
                num_failures += 1
                consecutive_failures += 1
                log_failure(user_id, 'Error')
            append_to_csv(user, spam_status)
            total_users += 1
        except Exception as e:
            log_failure(user_id, str(e))
            logging.error(f"user_id: {user_id} failed - {str(e)}")
            num_failures += 1
            consecutive_failures += 1
            append_to_csv(user, 'Error')
        if consecutive_failures == CONSECUTIVE_FAILURE_THRESHOLD:
            logging.warning(f"{consecutive_failures} consecutive failures. Waiting 5 seconds before retry.")
            print() 
            print(f"{consecutive_failures} consecutive failures. Waiting 5 seconds before retry.")
            time.sleep(5)
        elif consecutive_failures > CONSECUTIVE_FAILURE_THRESHOLD:
            save_progress(user_id, current_batch=current_batch, total_processed=total_users)
            logging.critical("More than consecutive failures. Exiting.")
            print() 
            print(f"More than {consecutive_failures} consecutive failures. Exiting.")
            raise SystemExit
        save_progress(user_id, current_batch=current_batch, total_processed=total_users)
    print()
    return rows[-1][0]


def main():
    try:
        conn = pyodbc.connect(ODBC_CONNECTION_STRING)
        cursor = conn.cursor()
    except Exception as e:
        logging.critical(f"Failed to connect to the database: {e}")
        print("Database connection failed. Check logs for details.")
        return
    global akismet_api_calls
    total_users_count = get_total_users(cursor)
    total_batches = math.ceil(total_users_count / BATCH_SIZE)

    progress = get_progress()
    last_user_id = progress.get('last_user_id', 0)
    current_batch = progress.get('current_batch', 1)
    total_processed = progress.get('total_processed', 0)
    akismet_api_calls = progress.get('akismet_api_calls', 0)

    if last_user_id == 0:
        try:
            cursor.execute("SELECT MAX(user_id) FROM [user]")
            result = cursor.fetchone()
            max_user_id = result[0] if result and result[0] is not None else 0
            last_user_id = max_user_id + 1  # So WHERE user_id < last_user_id includes max
            print(f"Starting fresh from newest user_id = {max_user_id}")
        except Exception as e:
            logging.critical(f"Error fetching MAX(user_id): {e}")
            print(f"Error fetching MAX(user_id): {e}")
            cursor.close()
            conn.close()
            return
    write_csv_header_if_needed()

    while True:
        last_user_id_new = process_batch(cursor, last_user_id, current_batch, total_batches)
        # Stop after one dry-run batch
        if last_user_id_new is None or DRY_RUN:
            break
        last_user_id = last_user_id_new
        current_batch += 1
        total_processed += BATCH_SIZE

    cursor.close()
    conn.close()

    logging.info("=== Summary Report ===")
    logging.info(f"Total users processed: {total_users}")
    logging.info(f"Spam detected: {spam_count}")
    logging.info(f"No spam: {not_spam_count}")
    logging.info(f"Failures: {num_failures}")
    logging.info(f"Akismet API calls: {akismet_api_calls}")

    print("\n✅ Script finished")
    print("============== Summary ==============")
    print(f" Users processed   : {total_users}")
    print(f" - Spam Found      : {spam_count}")
    print(f" - No Spam Found   : {not_spam_count}")
    print(f" Failures          : {num_failures}")
    print(f" Akismet API calls : {akismet_api_calls}")
    print("=====================================\n")

if __name__ == "__main__":
    main()

