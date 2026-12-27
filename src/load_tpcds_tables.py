import os
import csv
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

DATA_DIR = os.path.expanduser("~/BD12/dataset/tpcds/raw")
TRACE_DIR = os.path.expanduser("~/BD12/dataset/tpcds/processed")
os.makedirs(TRACE_DIR, exist_ok=True)

trace_records = []

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("BD12_TPCDS_Table_Loading")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def load_table(filename):
    path = "file://" + os.path.join(DATA_DIR, filename + ".dat")

    return (
        spark.read
        .option("sep", "|")
        .option("header", "false")
        .csv(path)
    )


# Load store_returns
store_returns = load_table("store_returns").select(
    col("_c0").cast("int").alias("sr_returned_date_sk"),
    col("_c3").cast("int").alias("sr_customer_sk"),
    col("_c7").cast("int").alias("sr_store_sk"),
    col("_c14").cast("double").alias("sr_fee")
)

# Load date_dim
date_dim = load_table("date_dim").select(
    col("_c0").cast("int").alias("d_date_sk"),
    col("_c6").cast("int").alias("d_year")
)

# Load store
store = load_table("store").select(
    col("_c0").cast("int").alias("s_store_sk"),
    col("_c24").alias("s_state")
)

# Load customer
customer = load_table("customer").select(
    col("_c0").cast("int").alias("c_customer_sk"),
    col("_c1").alias("c_customer_id")
)


# Register temporary SQL tables
store_returns.createOrReplaceTempView("store_returns")
date_dim.createOrReplaceTempView("date_dim")
store.createOrReplaceTempView("store")
customer.createOrReplaceTempView("customer")


# Display table information
tables = {
    "store_returns": store_returns,
    "date_dim": date_dim,
    "store": store,
    "customer": customer
}

for name, dataframe in tables.items():

    print(f"\nTable: {name}")
    print("Columns:", dataframe.columns)

    file_path = os.path.join(DATA_DIR, name + ".dat")

    start_time = datetime.now()
    start_clock = time.perf_counter()

    record_count = dataframe.count()

    end_clock = time.perf_counter()
    end_time = datetime.now()

    duration = end_clock - start_clock
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)

    print("Records:", record_count)
    print("Scan duration:", round(duration, 4), "seconds")

    trace_records.append({
        "file_id": name + ".dat",
        "start_timestamp": start_time.isoformat(),
        "end_timestamp": end_time.isoformat(),
        "operation": "READ",
        "file_size_mb": round(file_size_mb, 4),
        "workload_id": "TABLE_SCAN_VALIDATION",
        "records_read": record_count,
        "scan_duration_seconds": round(duration, 4)
    })


# Save actual Spark scan measurements

trace_path = os.path.join(
    TRACE_DIR,
    "tpcds_spark_scan_traces.csv"
)

with open(trace_path, "w", newline="") as file:

    fieldnames = [
        "file_id",
        "start_timestamp",
        "end_timestamp",
        "operation",
        "file_size_mb",
        "workload_id",
        "records_read",
        "scan_duration_seconds"
    ]

    writer = csv.DictWriter(file, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(trace_records)

print("\nSpark scan measurements saved:", trace_path)

print("\nAll four TPC-DS tables loaded successfully!")

# Execute TPC-DS Query 1 using Spark SQL
query_path = os.path.expanduser(
    "~/BD12/experiments/tpcds_sql/query1_spark.sql"
)

with open(query_path, "r") as file:
    query = file.read()

print("\nExecuting TPC-DS Query 1...")

result = spark.sql(query)

# Cache the result so subsequent actions do not rerun the query
result.cache()

query_start = datetime.now()
query_start_clock = time.perf_counter()

result_count = result.count()

query_end_clock = time.perf_counter()
query_end = datetime.now()

query_duration = query_end_clock - query_start_clock

print("\nQuery execution successful!")
print("Result count:", result_count)
print("Query duration:", round(query_duration, 4), "seconds")

result.show(20, truncate=False)

# Save query results
output_path = "file://" + os.path.expanduser(
    "~/BD12/results/metrics/tpcds_query1_result"
)

result.write.mode("overwrite").csv(output_path, header=True)

print("\nQuery results saved successfully!")
# Record Query 1 execution measurements

query_trace_path = os.path.expanduser(
    "~/BD12/results/metrics/tpcds_query_execution_traces.csv"
)

input_tables = [
    "store_returns",
    "date_dim",
    "store",
    "customer"
]

input_files = [
    table + ".dat" for table in input_tables
]

total_input_size_mb = sum(
    os.path.getsize(os.path.join(DATA_DIR, filename))
    for filename in input_files
) / (1024 * 1024)

query_trace = {
    "query_id": "TPCDS_Q1",
    "start_timestamp": query_start.isoformat(),
    "end_timestamp": query_end.isoformat(),
    "execution_duration_seconds": round(query_duration, 4),
    "input_files": ";".join(input_files),
    "total_input_size_mb": round(total_input_size_mb, 4),
    "output_records": result_count
}

file_exists = os.path.exists(query_trace_path)

with open(query_trace_path, "a", newline="") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=query_trace.keys()
    )

    if not file_exists or os.path.getsize(query_trace_path) == 0:
        writer.writeheader()

    writer.writerow(query_trace)

print("\nQuery execution measurements saved:", query_trace_path)

result.unpersist()

spark.stop()
