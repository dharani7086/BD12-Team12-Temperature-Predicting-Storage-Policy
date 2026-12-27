import pandas as pd
from pathlib import Path

from prediction import TemperaturePredictor
from policy_engine import StoragePolicyEngine
from cost_calculator import CostCalculator
from evaluation import PolicyEvaluator
from mongodb_manager import MongoDBManager


BASE_DIR = Path(__file__).resolve().parent.parent

DATASET_PATH = (
    BASE_DIR / "dataset" / "processed"
    / "synthetic_60day_ml_ready.csv"
)

FEATURE_COLUMNS = [
    "file_size_mb",
    "accesses_last_3_days",
    "accesses_last_7_days",
    "reads_last_7_days",
    "writes_last_7_days",
    "avg_accesses_last_7_days",
    "read_ratio_last_7_days",
    "access_trend",
    "days_since_last_access"
]


def main():

    print("\n========== BD12 BACKEND EXECUTION ==========\n")

    # 1. Load the processed dataset
    df = pd.read_csv(DATASET_PATH)

    print("Dataset loaded successfully!")
    print("Total historical records:", len(df))

    # 2. Select the latest record for each file
    df["date"] = pd.to_datetime(df["date"])

    latest_date = df["date"].max()

    latest_data = (
        df[df["date"] == latest_date]
        .copy()
        .reset_index(drop=True)
    )

    print("Latest feature date:", latest_date.date())
    print("Files selected:", len(latest_data))

    # 3. Prepare model input features
    model_input = latest_data[FEATURE_COLUMNS].copy()

    # 4. Predict file temperatures
    predictor = TemperaturePredictor()

    predictions = predictor.model.predict(model_input)

    latest_data["predicted_temperature"] = (
        predictor.encoder.inverse_transform(
            predictions.astype(int)
        )
    )

    print("\nTemperature predictions completed!")

    print(
        latest_data["predicted_temperature"].value_counts()
    )

    # 5. Apply storage policies
    policy_engine = StoragePolicyEngine()

    policy_results = policy_engine.apply_policy(
        latest_data[
            [
                "file_id",
                "file_size_mb",
                "reads_last_7_days",
                "predicted_temperature"
            ]
        ]
    )

    # 6. Calculate storage and conversion costs
    calculator = CostCalculator()

    cost_results = calculator.calculate_all_costs(
        policy_results
    )

    # 7. Evaluate policy results
    evaluator = PolicyEvaluator()

    evaluation_results = evaluator.evaluate(
        policy_results,
        cost_results
    )

    # 8. Store policy assignments in MongoDB
    manager = MongoDBManager()

    try:

        policy_records = policy_results.to_dict(
            orient="records"
        )

        manager.store_policy_assignments(
            policy_records
        )

        # 9. Retrieve stored records
        stored_records = manager.get_policy_assignments()

        print("\nMongoDB verification:")
        print("Stored records:", len(stored_records))
        print(
            "Unique file IDs:",
            len(set(record["file_id"] for record in stored_records))
        )

    finally:
        manager.close()

    # 10. Display final summary
    print("\n========== FINAL BACKEND SUMMARY ==========")

    for metric, value in evaluation_results.items():
        print(f"{metric}: {value}")

    print("\nBD12 backend execution completed successfully!")


if __name__ == "__main__":
    main()