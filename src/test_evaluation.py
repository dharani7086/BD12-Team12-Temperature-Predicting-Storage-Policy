import pandas as pd
from evaluation import PolicyEvaluator


sample_data = pd.DataFrame([
    {
        "file_id": "TEST001",
        "predicted_temperature": "HOT",
        "final_storage_policy": "3x_Replication",
        "conversion_status": "NOT_REQUIRED"
    },
    {
        "file_id": "TEST002",
        "predicted_temperature": "COLD",
        "final_storage_policy": "RS(6,3)_Erasure_Coding",
        "conversion_status": "PENDING"
    },
    {
        "file_id": "TEST003",
        "predicted_temperature": "WARM",
        "final_storage_policy": "3x_Replication",
        "conversion_status": "NOT_REQUIRED"
    }
])

cost_results = {
    "estimated_storage_saving_mb": 300.0,
    "estimated_storage_reduction_percent": 22.22,
    "estimated_conversion_io_mb": 500.0
}

evaluator = PolicyEvaluator()

results = evaluator.evaluate(sample_data, cost_results)