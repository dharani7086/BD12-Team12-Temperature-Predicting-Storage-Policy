import os
import csv
import shutil
from collections import defaultdict

BASE_DIR = os.path.expanduser("~/BD12")

DATA_DIR = os.path.join(BASE_DIR, "dataset/tpcds/raw")
METRICS_DIR = os.path.join(BASE_DIR, "results/metrics")
OUTPUT_DIR = os.path.join(BASE_DIR, "dataset/tpcds/processed")

EXECUTION_FILE = os.path.join(
    METRICS_DIR,
    "tpcds_query_execution_traces.csv"
)

OUTPUT_FILE = os.path.join(
    OUTPUT_DIR,
    "tpcds_access_traces.csv"
)

os.makedirs(OUTPUT_DIR, exist_ok=True)

if not os.path.exists(EXECUTION_FILE):
    raise FileNotFoundError(EXECUTION_FILE)

if os.path.exists(OUTPUT_FILE):
    backup_file = OUTPUT_FILE + ".previous_inventory_backup"
    shutil.copy2(OUTPUT_FILE, backup_file)
    print("Previous trace backed up:", backup_file)

with open(EXECUTION_FILE, "r", newline="") as file:
    executions = list(csv.DictReader(file))

if not executions:
    raise ValueError("No query execution records found.")

execution_counts = defaultdict(int)
trace_records = []

for execution in executions:

    query_id = execution["query_id"]
    timestamp = execution["start_timestamp"]

    execution_counts[query_id] += 1

    input_files = execution["input_files"].split(";")

    for filename in input_files:

        filename = filename.strip()

        if not filename:
            continue

        filepath = os.path.join(DATA_DIR, filename)

        if not os.path.isfile(filepath):
            raise FileNotFoundError(
                f"Input table file not found: {filepath}"
            )

        file_size_mb = os.path.getsize(filepath) / (1024 * 1024)

        trace_records.append({
            "file_id": filename,
            "timestamp": timestamp,
            "operation": "READ",
            "file_size_mb": round(file_size_mb, 4),
            "query_id": query_id,
            "execution_number": execution_counts[query_id],
            "execution_duration_seconds": execution[
                "execution_duration_seconds"
            ],
            "query_output_records": execution["output_records"]
        })

trace_records.sort(key=lambda row: row["timestamp"])

fieldnames = [
    "file_id",
    "timestamp",
    "operation",
    "file_size_mb",
    "query_id",
    "execution_number",
    "execution_duration_seconds",
    "query_output_records"
]

with open(OUTPUT_FILE, "w", newline="") as file:

    writer = csv.DictWriter(file, fieldnames=fieldnames)

    writer.writeheader()
    writer.writerows(trace_records)

unique_files = len(set(row["file_id"] for row in trace_records))

print("\nTPC-DS access trace generation completed!")
print("Total query executions:", len(executions))
print("Total file access events:", len(trace_records))
print("Unique table files accessed:", unique_files)
print("Saved to:", OUTPUT_FILE)
