class PolicyEvaluator:

    def __init__(self):
        print("Policy Evaluator initialized!")

    def evaluate(self, file_metadata, cost_results):

        total_files = len(file_metadata)

        temperature_distribution = (
            file_metadata["predicted_temperature"].value_counts()
        )

        policy_distribution = (
            file_metadata["final_storage_policy"].value_counts()
        )

        conversion_distribution = (
            file_metadata["conversion_status"].value_counts()
        )

        results = {
            "total_files": total_files,
            "hot_files": int(
                temperature_distribution.get("HOT", 0)
            ),
            "warm_files": int(
                temperature_distribution.get("WARM", 0)
            ),
            "cold_files": int(
                temperature_distribution.get("COLD", 0)
            ),
            "replication_files": int(
                policy_distribution.get("3x_Replication", 0)
            ),
            "erasure_coding_files": int(
                policy_distribution.get(
                    "RS(6,3)_Erasure_Coding", 0
                )
            ),
            "conversion_pending": int(
                conversion_distribution.get("PENDING", 0)
            ),
            "conversion_not_required": int(
                conversion_distribution.get("NOT_REQUIRED", 0)
            ),
            **cost_results
        }

        print("\nPolicy Evaluation Results")

        for metric, value in results.items():
            print(f"{metric}: {value}")

        return results