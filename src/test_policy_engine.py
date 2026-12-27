import pandas as pd
from policy_engine import StoragePolicyEngine


# Sample file metadata for testing
sample_data = pd.DataFrame([
    {
        "file_id": "TEST001",
        "file_size_mb": 100,
        "reads_last_7_days": 50,
        "predicted_temperature": "HOT"
    },
    {
        "file_id": "TEST002",
        "file_size_mb": 200,
        "reads_last_7_days": 5,
        "predicted_temperature": "COLD"
    },
    {
        "file_id": "TEST003",
        "file_size_mb": 150,
        "reads_last_7_days": 20,
        "predicted_temperature": "WARM"
    }
])


engine = StoragePolicyEngine()

results = engine.apply_policy(sample_data)

print("\nTest policy assignments:")
print(
    results[
        [
            "file_id",
            "predicted_temperature",
            "final_storage_policy",
            "conversion_required",
            "conversion_status"
        ]
    ]
)