import pandas as pd
from cost_calculator import CostCalculator


sample_data = pd.DataFrame([
    {
        "file_id": "TEST001",
        "file_size_mb": 100,
        "final_storage_policy": "3x_Replication"
    },
    {
        "file_id": "TEST002",
        "file_size_mb": 200,
        "final_storage_policy": "RS(6,3)_Erasure_Coding"
    },
    {
        "file_id": "TEST003",
        "file_size_mb": 150,
        "final_storage_policy": "3x_Replication"
    }
])


calculator = CostCalculator()

results = calculator.calculate_all_costs(sample_data)

print("\nFinal cost results:")
print(results)