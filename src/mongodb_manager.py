from pymongo import MongoClient, UpdateOne


class MongoDBManager:

    def __init__(self, uri="mongodb://localhost:27017/", database="BD12"):

        self.client = MongoClient(
            uri,
            serverSelectionTimeoutMS=5000
        )

        self.client.admin.command("ping")

        self.db = self.client[database]
        self.collection = self.db["policy_assignments"]

        self.collection.create_index(
            "file_id",
            unique=True
        )

        print("MongoDB connection successful!")

    def store_policy_assignments(self, records):

        operations = []

        for record in records:
            operations.append(
                UpdateOne(
                    {"file_id": record["file_id"]},
                    {"$set": record},
                    upsert=True
                )
            )

        if operations:
            result = self.collection.bulk_write(operations)

            print("Policy assignments stored successfully!")
            print("New records inserted:", result.upserted_count)
            print("Existing records updated:", result.modified_count)

        else:
            print("No records to store.")

    def get_policy_assignments(self):

        records = list(
            self.collection.find({}, {"_id": 0})
        )

        print("Total policy assignments:", len(records))

        return records

    def update_conversion_status(self, file_id, status):

        allowed_statuses = [
            "PENDING",
            "NOT_REQUIRED",
            "COMPLETED",
            "FAILED"
        ]

        if status not in allowed_statuses:
            raise ValueError("Invalid conversion status")

        result = self.collection.update_one(
            {"file_id": file_id},
            {"$set": {"conversion_status": status}}
        )

        if result.matched_count:
            print(f"Conversion status updated for {file_id}: {status}")
        else:
            print(f"File not found: {file_id}")

    def close(self):

        self.client.close()
        print("MongoDB connection closed.")