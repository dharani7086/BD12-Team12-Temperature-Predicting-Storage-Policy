import os
import csv
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE_DIR = os.path.expanduser("~/BD12")
DATA_DIR = os.path.join(BASE_DIR, "dataset/tpcds/raw")
SQL_FILE = os.path.join(BASE_DIR, "experiments/tpcds_sql/query6_spark.sql")
OUTPUT_DIR = os.path.join(BASE_DIR, "results/metrics/tpcds_query6_result")
TRACE_FILE = os.path.join(
    BASE_DIR, "results/metrics/tpcds_query_execution_traces.csv"
)

spark = (
    SparkSession.builder
    .appName("TPCDS_Query6")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def load_table(filename):
    path = "file://" + os.path.join(DATA_DIR, filename + ".dat")

    return spark.read \
        .option("delimiter", "|") \
        .option("header", "false") \
        .csv(path)


print("Loading TPC-DS tables...")

customer_address = load_table("customer_address").select(
    col("_c0").cast("int").alias("ca_address_sk"),
    col("_c8").alias("ca_state")
)

customer = load_table("customer").select(
    col("_c0").cast("int").alias("c_customer_sk"),
    col("_c4").cast("int").alias("c_current_addr_sk")
)

store_sales = load_table("store_sales").select(
    col("_c0").cast("int").alias("ss_sold_date_sk"),
    col("_c2").cast("int").alias("ss_item_sk"),
    col("_c3").cast("int").alias("ss_customer_sk")
)

date_dim = load_table("date_dim").select(
    col("_c0").cast("int").alias("d_date_sk"),
    col("_c3").cast("int").alias("d_month_seq"),
    col("_c6").cast("int").alias("d_year"),
    col("_c8").cast("int").alias("d_moy")
)

item = load_table("item").select(
    col("_c0").cast("int").alias("i_item_sk"),
    col("_c5").cast("double").alias("i_current_price"),
    col("_c12").alias("i_category")
)

customer_address.createOrReplaceTempView("customer_address")
customer.createOrReplaceTempView("customer")
store_sales.createOrReplaceTempView("store_sales")
date_dim.createOrReplaceTempView("date_dim")
item.createOrReplaceTempView("item")

print("All five tables registered.")
print("Executing TPC-DS Query 6...")

with open(SQL_FILE, "r") as file:
    query = file.read()

start_timestamp = datetime.now().isoformat()
start_time = time.time()

result = spark.sql(query).cache()
output_records = result.count()

execution_duration = round(time.time() - start_time, 4)
end_timestamp = datetime.now().isoformat()

os.makedirs(OUTPUT_DIR, exist_ok=True)

result.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("file://" + OUTPUT_DIR)

result.unpersist()

input_files = [
    "customer_address.dat",
    "customer.dat",
    "store_sales.dat",
    "date_dim.dat",
    "item.dat"
]

total_input_size_mb = sum(
    os.path.getsize(os.path.join(DATA_DIR, name))
    for name in input_files
) / (1024 * 1024)

trace_record = {
    "query_id": "TPCDS_Q6",
    "start_timestamp": start_timestamp,
    "end_timestamp": end_timestamp,
    "execution_duration_seconds": execution_duration,
    "input_files": ";".join(input_files),
    "total_input_size_mb": round(total_input_size_mb, 4),
    "output_records": output_records
}

file_exists = os.path.exists(TRACE_FILE)

with open(TRACE_FILE, "a", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=trace_record.keys())

    if not file_exists:
        writer.writeheader()

    writer.writerow(trace_record)

print("\nTPC-DS QUERY 6 COMPLETED")
print("Output records:", output_records)
print("Execution time:", execution_duration, "seconds")
print("Associated input file size:", round(total_input_size_mb, 2), "MB")
print("Results saved to:", OUTPUT_DIR)
print("Execution trace updated:", TRACE_FILE)

spark.stop()
