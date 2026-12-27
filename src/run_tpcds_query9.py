import os
import csv
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


BASE_DIR = os.path.expanduser("~/BD12")

DATA_DIR = os.path.join(BASE_DIR, "dataset/tpcds/raw")
SQL_FILE = os.path.join(
    BASE_DIR, "experiments/tpcds_sql/query9_spark.sql"
)

RESULT_DIR = os.path.join(
    BASE_DIR, "results/metrics/tpcds_query9_result"
)

TRACE_FILE = os.path.join(
    BASE_DIR, "results/metrics/tpcds_query_execution_traces.csv"
)


def get_file_size(filename):
    path = os.path.join(DATA_DIR, filename)

    if os.path.exists(path):
        return os.path.getsize(path)

    raise FileNotFoundError(f"Dataset file not found: {path}")


def main():

    print("Starting TPC-DS Query 9...")

    spark = (
        SparkSession.builder
        .appName("TPCDS_Query9")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\nLoading store_sales table...")

        store_sales_path = "file://" + os.path.join(DATA_DIR, "store_sales.dat")

        store_sales_raw = (
            spark.read
            .option("delimiter", "|")
            .option("header", "false")
            .csv(store_sales_path)
        )

        store_sales = store_sales_raw.select(
            col("_c10").cast("int").alias("ss_quantity"),
            col("_c14").cast("double").alias("ss_ext_discount_amt"),
            col("_c22").cast("double").alias("ss_net_profit")
        )

        store_sales.createOrReplaceTempView("store_sales")

        print("store_sales table loaded.")

        print("\nLoading reason table...")

        reason_path = "file://" + os.path.join(DATA_DIR, "reason.dat")

        reason_raw = (
            spark.read
            .option("delimiter", "|")
            .option("header", "false")
            .csv(reason_path)
        )

        reason = reason_raw.select(
            col("_c0").cast("int").alias("r_reason_sk")
        )

        reason.createOrReplaceTempView("reason")

        print("reason table loaded.")    

        print("\nReading Query 9 SQL...")

        with open(SQL_FILE, "r") as file:
            query = file.read()

        print("\nExecuting TPC-DS Query 9...")

        start_timestamp = datetime.now().isoformat()
        start_time = time.time()

        result = spark.sql(query)

        result_rows = result.collect()

        end_time = time.time()
        end_timestamp = datetime.now().isoformat()

        execution_duration = round(end_time - start_time, 4)

        print("\nQuery 9 execution completed.")

        print("\nQuery 9 Results:")
        result.show(truncate=False)

        output_records = len(result_rows)

        print("Output records:", output_records)
        print("Execution time:", execution_duration, "seconds")

        print("\nSaving Query 9 results...")

        (
            result.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", "true")
            .csv("file://" + RESULT_DIR)
        )

        print("Results saved at:", RESULT_DIR)

        input_files = "store_sales.dat;reason.dat"

        total_input_size = (
            get_file_size("store_sales.dat")
            + get_file_size("reason.dat")
        ) / (1024 * 1024)

        trace_record = [
            "TPCDS_Q9",
            start_timestamp,
            end_timestamp,
            execution_duration,
            input_files,
            round(total_input_size, 4),
            output_records
        ]

        os.makedirs(os.path.dirname(TRACE_FILE), exist_ok=True)

        file_exists = os.path.exists(TRACE_FILE)

        with open(TRACE_FILE, "a", newline="") as file:
            writer = csv.writer(file)

            if not file_exists or os.path.getsize(TRACE_FILE) == 0:
                writer.writerow([
                    "query_id",
                    "start_timestamp",
                    "end_timestamp",
                    "execution_duration_seconds",
                    "input_files",
                    "total_input_size_mb",
                    "output_records"
                ])

            writer.writerow(trace_record)

        print("\nExecution trace saved successfully.")

        print("\nTPC-DS Query 9 completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
