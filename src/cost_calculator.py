import numpy as np
import pandas as pd


class CostCalculator:

    def __init__(self):

        self.replication_factor = 3
        self.ec_storage_factor = 1.5
        self.ec_data_shards = 6
        self.ec_parity_shards = 3

        print("Cost Calculator initialized!")

    def calculate_storage_cost(self, file_metadata):

        data = file_metadata.copy()

        data["replication_storage_mb"] = (
            data["file_size_mb"] * self.replication_factor
        )

        data["erasure_coding_storage_mb"] = (
            data["file_size_mb"] * self.ec_storage_factor
        )

        data["final_storage_used_mb"] = np.where(
            data["final_storage_policy"] == "3x_Replication",
            data["replication_storage_mb"],
            data["erasure_coding_storage_mb"]
        )

        data["estimated_storage_saving_mb"] = (
            data["replication_storage_mb"]
            - data["final_storage_used_mb"]
        )

        total_replication_storage = (
            data["replication_storage_mb"].sum()
        )

        total_policy_storage = (
            data["final_storage_used_mb"].sum()
        )

        total_storage_saving = (
            data["estimated_storage_saving_mb"].sum()
        )

        storage_reduction_percent = (
            total_storage_saving / total_replication_storage * 100
            if total_replication_storage > 0
            else 0
        )

        return {
            "all_replication_storage_mb": total_replication_storage,
            "final_policy_storage_mb": total_policy_storage,
            "estimated_storage_saving_mb": total_storage_saving,
            "estimated_storage_reduction_percent": storage_reduction_percent
        }

    def calculate_conversion_io(self, file_metadata):

        data = file_metadata.copy()

        data["replication_to_ec_read_io_mb"] = (
            data["file_size_mb"]
        )

        data["replication_to_ec_write_io_mb"] = (
            data["file_size_mb"] * self.ec_storage_factor
        )

        data["estimated_conversion_io_mb"] = np.where(
            data["final_storage_policy"] == "RS(6,3)_Erasure_Coding",
            data["replication_to_ec_read_io_mb"]
            + data["replication_to_ec_write_io_mb"],
            0
        )

        total_conversion_io = (
            data["estimated_conversion_io_mb"].sum()
        )

        converted_files_recommended = (
            data["final_storage_policy"]
            == "RS(6,3)_Erasure_Coding"
        ).sum()

        return {
            "estimated_conversion_io_mb": total_conversion_io,
            "files_recommended_for_ec": int(converted_files_recommended)
        }

    def calculate_all_costs(self, file_metadata):

        storage_results = self.calculate_storage_cost(file_metadata)

        conversion_results = self.calculate_conversion_io(file_metadata)

        results = {
            **storage_results,
            **conversion_results
        }

        print("\nCost calculation completed!")

        for metric, value in results.items():
            print(f"{metric}: {value}")

        return results