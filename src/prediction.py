import joblib
import pandas as pd
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent
MODEL_DIR = BASE_DIR / "models"

MODEL_PATH = MODEL_DIR / "xgboost_60day_model.pkl"
ENCODER_PATH = MODEL_DIR / "temperature_60day_label_encoder.pkl"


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


class TemperaturePredictor:

    def __init__(self):

        self.model = joblib.load(MODEL_PATH)
        self.encoder = joblib.load(ENCODER_PATH)

        print("Temperature prediction model loaded successfully!")

    def predict_temperature(self, file_features):

        input_df = pd.DataFrame(
            [file_features],
            columns=FEATURE_COLUMNS
        )

        prediction = self.model.predict(input_df)

        temperature = self.encoder.inverse_transform(
            prediction.astype(int)
        )

        return temperature[0]


if __name__ == "__main__":

    predictor = TemperaturePredictor()

    sample_file = {
        "file_size_mb": 200,
        "accesses_last_3_days": 15,
        "accesses_last_7_days": 30,
        "reads_last_7_days": 24,
        "writes_last_7_days": 6,
        "avg_accesses_last_7_days": 4.28,
        "read_ratio_last_7_days": 0.8,
        "access_trend": 1.5,
        "days_since_last_access": 1
    }

    result = predictor.predict_temperature(sample_file)

    print("Predicted file temperature:", result)