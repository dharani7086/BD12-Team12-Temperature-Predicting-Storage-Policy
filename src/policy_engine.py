import numpy as np
import pandas as pd


class StoragePolicyEngine:

    def __init__(self):

        self.storage_weight = 0.5
        self.conversion_weight = 0.2
        self.read_weight = 0.3

        print("Storage Policy Engine initialized!")

    def apply_policy(self, file_metadata):

        file_metadata = file_metadata.copy()

        required_columns = [
            "file_id",
            "file_size_mb",
            "reads_last_7_days",
            "predicted_temperature"
        ]

        missing_columns = [
            col for col in required_columns
            if col not in file_metadata.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}"
            )

        if file_metadata["file_id"].duplicated().any():
            raise ValueError("Duplicate file IDs found.")

        if not file_metadata["predicted_temperature"].isin(
            ["HOT", "WARM", "COLD"]
        ).all():
            raise ValueError("Invalid temperature labels found.")

        if (
            file_metadata["file_size_mb"].isna().any()
            or (file_metadata["file_size_mb"] <= 0).any()
        ):
            raise ValueError("File sizes must be positive.")

        if (
            file_metadata["reads_last_7_days"].isna().any()
            or (file_metadata["reads_last_7_days"] < 0).any()
        ):
            raise ValueError("Read counts must be non-negative.")

        # Establish current storage policy
        file_metadata["current_storage_policy"] = "3x_Replication"

        # Initial policy assignment
        file_metadata["initial_storage_policy"] = np.select(
            [
                file_metadata["predicted_temperature"] == "HOT",
                file_metadata["predicted_temperature"] == "COLD"
            ],
            [
                "3x_Replication",
                "RS(6,3)_Erasure_Coding"
            ],
            default="Cost_Aware_Decision"
        )

        # Storage calculations
        file_metadata["replication_storage_mb"] = (
            file_metadata["file_size_mb"] * 3
        )

        file_metadata["erasure_coding_storage_mb"] = (
            file_metadata["file_size_mb"] * 1.5
        )

        file_metadata["potential_storage_saving_mb"] = (
            file_metadata["replication_storage_mb"]
            - file_metadata["erasure_coding_storage_mb"]
        )

        # Replication to EC conversion I/O
        file_metadata["replication_to_ec_read_io_mb"] = (
            file_metadata["file_size_mb"]
        )

        file_metadata["replication_to_ec_write_io_mb"] = (
            file_metadata["file_size_mb"] * 1.5
        )

        file_metadata["replication_to_ec_total_io_mb"] = (
            file_metadata["replication_to_ec_read_io_mb"]
            + file_metadata["replication_to_ec_write_io_mb"]
        )

        # WARM-file cost-aware decision
        warm_mask = (
            file_metadata["predicted_temperature"] == "WARM"
        )

        warm_files = file_metadata.loc[warm_mask].copy()

        if not warm_files.empty:

            warm_files["normalized_storage_saving"] = (
                warm_files["potential_storage_saving_mb"]
                / warm_files["potential_storage_saving_mb"].max()
            )

            warm_files["normalized_conversion_cost"] = (
                warm_files["replication_to_ec_total_io_mb"]
                / warm_files["replication_to_ec_total_io_mb"].max()
            )

            warm_files["normalized_read_load"] = (
                warm_files["reads_last_7_days"]
                / warm_files["reads_last_7_days"].max()
                if warm_files["reads_last_7_days"].max() > 0
                else 0
            )

            warm_files["ec_conversion_benefit"] = (
                self.storage_weight
                * warm_files["normalized_storage_saving"]
                - self.conversion_weight
                * warm_files["normalized_conversion_cost"]
                - self.read_weight
                * warm_files["normalized_read_load"]
            )

            warm_files["warm_policy_decision"] = np.where(
                warm_files["ec_conversion_benefit"] > 0,
                "RS(6,3)_Erasure_Coding",
                "3x_Replication"
            )

            file_metadata.loc[warm_mask, "final_storage_policy"] = (
                warm_files["warm_policy_decision"]
            )

        # Final policy assignment for HOT and COLD files
        non_warm_mask = ~warm_mask

        file_metadata.loc[
            non_warm_mask, "final_storage_policy"
        ] = file_metadata.loc[
            non_warm_mask, "initial_storage_policy"
        ]

        # Final storage calculation
        file_metadata["final_storage_used_mb"] = np.where(
            file_metadata["final_storage_policy"] == "3x_Replication",
            file_metadata["replication_storage_mb"],
            file_metadata["erasure_coding_storage_mb"]
        )

        file_metadata["estimated_storage_saving_mb"] = (
            file_metadata["replication_storage_mb"]
            - file_metadata["final_storage_used_mb"]
        )

        # Estimated conversion I/O
        file_metadata["estimated_conversion_io_mb"] = np.where(
            file_metadata["final_storage_policy"]
            == "RS(6,3)_Erasure_Coding",
            file_metadata["replication_to_ec_total_io_mb"],
            0
        )

        # Conversion decision
        file_metadata["conversion_required"] = (
            file_metadata["current_storage_policy"]
            != file_metadata["final_storage_policy"]
        )

        file_metadata["conversion_status"] = np.where(
            file_metadata["conversion_required"],
            "PENDING",
            "NOT_REQUIRED"
        )

        print("\nStorage policy decisions completed!")

        print("\nTemperature distribution:")
        print(
            file_metadata["predicted_temperature"].value_counts()
        )

        print("\nFinal storage policy distribution:")
        print(
            file_metadata["final_storage_policy"].value_counts()
        )

        print("\nConversion decisions:")
        print(
            file_metadata["conversion_required"].value_counts()
        )

        print(
            "\nEstimated storage saving (MB):",
            file_metadata["estimated_storage_saving_mb"].sum()
        )

        print(
            "Estimated conversion I/O (MB):",
            file_metadata["estimated_conversion_io_mb"].sum()
        )

        return file_metadata