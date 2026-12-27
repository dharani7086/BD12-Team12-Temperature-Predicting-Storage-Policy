import os
import csv
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

DATA_DIR = os.path.expanduser("~/BD12/dataset/tpcds/raw")
TRACE_DIR = os.path.expanduser("~/BD12/dataset/tpcds/processed")
RESULT_DIR = os.path.expanduser("~/BD12/results/metrics/tpcds_query3_result")

os.makedirs(TRACE_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("BD12_TPCDS_Query3")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def load_table(name):
    path = "file://" + os.path.join(DATA_DIR, name + ".dat")

    return (
        spark.read
        .option("sep", "|")
        .option("header", "false")
        .csv(path)
    )


print("Loading date_dim...")
date_dim = load_table("date_dim").select(
    col("_c0").cast("int").alias("d_date_sk"),
    col("_c6").cast("int").alias("d_year"),
    col("_c8").cast("int").alias("d_moy")
)

print("Loading item...")
item = load_table("item").select(
    col("_c0").cast("int").alias("i_item_sk"),
    col("_c7").cast("int").alias("i_brand_id"),
    col("_c8").alias("i_brand"),
    col("_c13").cast("int").alias("i_manufact_id")
)

print("Loading store_sales...")
store_sales = load_table("store_sales").select(
    col("_c0").cast("int").alias("ss_sold_date_sk"),
    col("_c2").cast("int").alias("ss_item_sk"),
    col("_c15").cast("double").alias("ss_ext_sales_price")
)

date_dim.createOrReplaceTempView("date_dim")
item.createOrReplaceTempView("item")
store_sales.createOrReplaceTempView("store_sales")

print("All Query 3 tables registered.")

query_path = os.path.expanduser(
    "~/BD12/experiments/tpcds_sql/query3_spark.sql"
)

with open(query_path) as f:
    query = f.read()

print("Executing TPC-DS Query 3...")

start_time = datetime.now()
start_clock = time.perf_counter()

result = spark.sql(query).cache()
result_count = result.count()

duration = time.perf_counter() - start_clock
end_time = datetime.now()

print("Query 3 executed successfully.")
print("Output records:", result_count)
print("Execution duration:", round(duration, 4), "seconds")

result.show(20, truncate=False)

output_path = "file://" + RESULT_DIR
result.write.mode("overwrite").option("header", "true").csv(output_path)

input_tables = ["date_dim", "store_sales", "item"]
input_files = [name + ".dat" for name in input_tables]

total_size = sum(
    os.path.getsize(os.path.join(DATA_DIR, name))
    for name in input_files
) / (1024 * 1024)

trace_path = os.path.expanduser(
    "~/BD12/results/metrics/tpcds_query_execution_traces.csv"
)

record = {
    "query_id": "TPCDS_Q3",
    "start_timestamp": start_time.isoformat(),
    "end_timestamp": end_time.isoformat(),
    "execution_duration_seconds": round(duration, 4),
    "input_files": ";".join(input_files),
    "total_input_size_mb": round(total_size, 4),
    "output_records": result_count
}

write_header = not os.path.exists(trace_path)

with open(trace_path, "a", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=record.keys())

    if write_header:
        writer.writeheader()

    writer.writerow(record)

print("Query 3 results and measurements saved.")

result.unpersist()
spark.stop()
