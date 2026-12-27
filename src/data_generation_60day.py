import os
import numpy as np
import pandas as pd

np.random.seed(42)

NUM_FILES = 1000
NUM_DAYS = 60

OUTPUT_DIR = "dataset/synthetic_60day"
os.makedirs(OUTPUT_DIR, exist_ok=True)

file_ids = [f"F{i:04d}" for i in range(1, NUM_FILES + 1)]

file_sizes = {
    file_id: round(np.random.uniform(10, 1000), 2)
    for file_id in file_ids
}

temperatures = {}

for i, file_id in enumerate(file_ids):
    if i < 200:
        temperatures[file_id] = "Hot"
    elif i < 500:
        temperatures[file_id] = "Warm"
    else:
        temperatures[file_id] = "Cold"

records = []

start_date = pd.Timestamp("2026-01-01")

for day in range(NUM_DAYS):

    current_date = start_date + pd.Timedelta(days=day)

    for file_id in file_ids:

        temperature = temperatures[file_id]

        if temperature == "Hot":
            num_accesses = np.random.poisson(8)
        elif temperature == "Warm":
            num_accesses = np.random.poisson(3)
        else:
            num_accesses = np.random.poisson(0.5)

        for _ in range(num_accesses):

            timestamp = current_date + pd.Timedelta(
                seconds=int(np.random.randint(0, 86400))
            )

            operation = np.random.choice(
                ["READ", "WRITE"],
                p=[0.85, 0.15]
            )

            records.append({
                "file_id": file_id,
                "timestamp": timestamp,
                "operation": operation,
                "file_size_mb": file_sizes[file_id],
                "temperature_at_access": temperature
            })

    if (day + 1) % 10 == 0 and day < NUM_DAYS - 1:

        selected_files = np.random.choice(
            file_ids,
            size=100,
            replace=False
        )

        for file_id in selected_files:

            current = temperatures[file_id]

            if current == "Hot":
                temperatures[file_id] = "Cold"
            elif current == "Cold":
                temperatures[file_id] = "Hot"
            else:
                temperatures[file_id] = np.random.choice(
                    ["Hot", "Cold"]
                )

df = pd.DataFrame(records)

df = df.sort_values("timestamp").reset_index(drop=True)

df["access_count_so_far"] = (
    df.groupby("file_id").cumcount() + 1
)

output_file = os.path.join(
    OUTPUT_DIR,
    "synthetic_access_traces_60day.csv"
)

df.to_csv(output_file, index=False)

print("60-DAY SYNTHETIC DATASET GENERATED")
print("---------------------------------")
print("Total records:", len(df))
print("Unique files:", df["file_id"].nunique())
print("Columns:", list(df.columns))
print("Date range:", df["timestamp"].min(), "to", df["timestamp"].max())

print("\nTemperature distribution:")
print(
    df.groupby("temperature_at_access")["file_id"]
    .nunique()
)

print("\nFirst five records:")
print(df.head())

print("\nSaved to:", output_file)