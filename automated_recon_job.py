# Databricks notebook source
# MAGIC %md
# MAGIC # Automated Reconciliation Job
# MAGIC 
# MAGIC This notebook automates the following steps:
# MAGIC 1. Query Walmart DB for the most recent transaction
# MAGIC 2. Extract order date, global ID, and transaction amount
# MAGIC 3. Calculate days ago by comparing today's date with most recent transaction date
# MAGIC 4. Build an insert query to add a new value in TLOG with the Walmart transaction data
# MAGIC 5. Run recon job with the right parameters (using days ago value)
# MAGIC 6. Query recon table and validate results

# COMMAND ----------

# MAGIC %run ./recon_utils

# COMMAND ----------

# DBTITLE 1,Import Required Libraries
from datetime import datetime, timezone, timedelta
import random
import uuid

# COMMAND ----------

# DBTITLE 1,Define Global Variables
# Set up the recon type - modify as needed
define_global_constants('single_msg')

# COMMAND ----------

# DBTITLE 1,Step 1: Search Walmart DB for Most Recent Transaction
def get_most_recent_transaction():
    """
    Query Walmart DB for the most recent transaction
    """
    query = f"""
        SELECT TOP 1
            nlog_id as global_id,
            settlement_amt as transaction_amt,
            settlement_date as order_date
        FROM {PRIMARY_SCHEMA}.{PRIMARY_TABLE}
        WHERE 
            is_deleted = 0
            AND settlement_amt IS NOT NULL
            AND settlement_date IS NOT NULL
        ORDER BY crtd_dt DESC
    """
    
    log(f"Executing query to find most recent Walmart transaction")
    result_df = db_read(query)
    
    if result_df is None or result_df.count() == 0:
        raise Exception("No recent transactions found in the Walmart database")
    
    # Convert to dictionary for easier access
    result = result_df.collect()[0].asDict()
    log(f"Found most recent Walmart transaction: {result}")
    
    return result

# Execute the function
recent_transaction = get_most_recent_transaction()
display(spark.createDataFrame([recent_transaction]))

# COMMAND ----------

# DBTITLE 1,Step 2: Extract Transaction Details
global_id = recent_transaction['global_id']
transaction_amt = recent_transaction['transaction_amt']
order_date = recent_transaction['order_date']

log(f"Extracted transaction details:")
log(f"Global ID: {global_id}")
log(f"Transaction Amount: {transaction_amt}")
log(f"Order Date: {order_date}")

# COMMAND ----------

# DBTITLE 1,Step 3: Calculate Days Since Most Recent Transaction
def calculate_days_since_transaction(order_date_str):
    """
    Calculate the number of days between the transaction date and today
    """
    # Parse the order date string to datetime object
    if isinstance(order_date_str, str):
        # Handle different date formats
        try:
            order_date = datetime.strptime(order_date_str, "%Y-%m-%dT%H:%M:%S")
        except ValueError:
            try:
                order_date = datetime.strptime(order_date_str, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                order_date = datetime.strptime(order_date_str, "%Y-%m-%d")
    else:
        # If it's already a datetime object
        order_date = order_date_str
    
    # Get today's date
    today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    
    # Calculate the difference in days
    days_ago = (today - order_date.replace(hour=0, minute=0, second=0, microsecond=0)).days
    
    return days_ago

days_since_transaction = calculate_days_since_transaction(order_date)
log(f"Days since most recent transaction: {days_since_transaction}")

# COMMAND ----------

# DBTITLE 1,Step 4: Insert Transaction in TLOG with Walmart Transaction Data
def insert_transaction_in_tlog():
    """
    Build an insert query to add a new value in TLOG with the Walmart transaction data
    """
    # Get schema of secondary table
    secondary_schema_dict = get_table_schema_dict(SECONDARY_SCHEMA, SECONDARY_TABLE, db_read)
    
    # Create a test case with the extracted Walmart data
    test_case = [{
        "id": "recon-validation",
        "desc": "Automated recon validation",
        "nlog_data": {
            "nlog_id": global_id,
            "settlement_amt": transaction_amt,
            "settlement_date": order_date
        },
        "tlog_data": {
            "txn_log_id": str(uuid.uuid4()).upper(),
            "settlemnt_amt": transaction_amt,
            "settlemnt_dt": order_date,
            "evnt_nme": "AUTHORIZATION_APPROVED",
            "txn_msg_typ": "FIN_REQ",
            "txn_typ": "FIN_REQ",
            "orig_txn_txn_typ": "FIN_REQ"
        }
    }]
    
    # Override with standard values
    test_suite = override_test_suite(test_case)
    
    # Generate rows for TLOG
    secondary_rows = generate_rows(test_suite, secondary_schema_dict, source_key="tlog_data")
    
    # Write to TLOG table
    create_and_write_df(
        secondary_rows, 
        drop_cols=["ledger_start_sequence_number", "ledger_start_transaction_id"], 
        schema=SECONDARY_SCHEMA, 
        table=SECONDARY_TABLE, 
        mode="append"
    )
    
    # Return the txn_log_id for later reference
    return test_suite[0]["tlog_data"]["txn_log_id"]

# Insert transaction in TLOG and get the txn_log_id
txn_log_id = insert_transaction_in_tlog()
log(f"Inserted transaction in TLOG with txn_log_id: {txn_log_id}")

# COMMAND ----------

# DBTITLE 1,Step 5: Run Recon Job with Days Ago Parameter
def trigger_recon_job():
    """
    Trigger the reconciliation job programmatically
    """
    import copy
    import sys
    
    # Backup original sys.path
    sys_path_original = copy.deepcopy(sys.path)
    sys_path_filtered = [item for item in sys_path_original if 'bundles' not in item]
    sys.path = sys_path_filtered
    
    # Generate a unique job run ID
    job_run_id = str(random.randint(0, 999999999999999))
    
    # Set up arguments for the recon job
    args = [
        'main.py',
        '--env', 'qa',
        '--job_name', '[automated] MC Single Message Reconciliation',
        '--job_id', '000000000000001',
        '--job_run_id', job_run_id,
        '--job_start_time', str(int(datetime.now(timezone.utc).timestamp() * 1000)),
        '--recon_from_days_ago', str(days_since_transaction + 1),  # Add 1 to ensure we include the transaction date
        '--recon_to_days_ago', '0',
        '--retry_window', '2',
        '--start_time', '00:00:00',
        '--end_time', '23:59:59',
        '--is_forced_rerun', 'yes',  # Force rerun to ensure we process the transaction
        '--schema', PRIMARY_SCHEMA,
        '--secondary_schema', SECONDARY_SCHEMA,
    ]
    
    log(f'Executing recon job with job_run_id: {job_run_id}')
    log(f'Using recon_from_days_ago: {days_since_transaction + 1}')
    
    # Execute the recon job
    script_output = execute_script_with_args(
        '/Workspace/bundles/qa/mc_single_message_reconciliation/files/src/sgl_msg_recon/main.py', 
        args
    )
    
    # Log job output
    log("Recon job output:")
    print(script_output)
    
    # Restore original sys.path
    sys.path = sys_path_original
    
    return job_run_id

# Trigger the recon job
job_run_id = trigger_recon_job()
log(f"Recon job completed with job_run_id: {job_run_id}")

# COMMAND ----------

# DBTITLE 1,Step 6: Query Recon Table and Validate Results
def check_recon_results():
    """
    Query the recon table and validate that match status equals to MATCHED
    """
    # Wait a few seconds to ensure the recon job has completed
    import time
    time.sleep(5)
    
    # Generate SQL to check match status
    sql = generate_status_check_sql(
        PRIMARY_SCHEMA,
        OUTPUT_TABLE,
        global_id,
        txn_log_id
    )
    
    log(f"Checking recon results with SQL: {sql}")
    
    # Execute the query
    status_df = db_read(sql)
    
    if status_df is None or status_df.count() == 0:
        log("No recon results found. The recon job may have failed or not processed our transaction.")
        return False
    
    # Get match statuses
    match_statuses = [row["match_status"] for row in status_df.select("match_status").collect()]
    log(f"Found match statuses: {match_statuses}")
    
    # Check if MATCHED is in the results
    is_matched = "MATCHED" in match_statuses
    
    if is_matched:
        log("✅ SUCCESS: Reconciliation successful! Match status is MATCHED.")
    else:
        log("❌ FAILURE: Reconciliation failed! Match status is not MATCHED.")
    
    # Display the results
    display(status_df)
    
    return is_matched

# Check the recon results
is_matched = check_recon_results()

# COMMAND ----------

# DBTITLE 1,Summary
# Create a summary dataframe
summary_data = [{
    "Global ID": global_id,
    "Transaction Amount": transaction_amt,
    "Order Date": order_date,
    "Days Since Transaction": days_since_transaction,
    "Transaction Log ID": txn_log_id,
    "Job Run ID": job_run_id,
    "Reconciliation Status": "MATCHED" if is_matched else "NOT MATCHED"
}]

summary_df = spark.createDataFrame(summary_data)
display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC 
# MAGIC 1. Schedule this notebook to run on a regular basis
# MAGIC 2. Set up alerts if reconciliation fails
# MAGIC 3. Add more detailed error handling and reporting
