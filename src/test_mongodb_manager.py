from mongodb_manager import MongoDBManager


manager = MongoDBManager()

try:
    records = manager.get_policy_assignments()

    print("\nTotal records retrieved:", len(records))

    unique_ids = len(set(record["file_id"] for record in records))

    print("Unique file IDs:", unique_ids)

    if records:
        sample_file = records[0]["file_id"]

        sample = manager.collection.find_one(
            {"file_id": sample_file},
            {"_id": 0}
        )

        print("\nSample policy record:")
        print(sample)

finally:
    manager.close()