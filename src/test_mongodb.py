from pymongo import MongoClient

try:
    client = MongoClient(
        "mongodb://localhost:27017/",
        serverSelectionTimeoutMS=5000
    )

    client.admin.command("ping")

    db = client["BD12"]

    metadata_collection = db["file_metadata"]
    policy_collection = db["policy_assignments"]

    print("MongoDB connection successful!")

    print("\nDatabase:", db.name)

    print(
        "File metadata records:",
        metadata_collection.count_documents({})
    )

    print(
        "Policy assignment records:",
        policy_collection.count_documents({})
    )

    print(
        "Unique file IDs:",
        len(policy_collection.distinct("file_id"))
    )

    print("\nConversion status distribution:")

    print(
        policy_collection.distinct("conversion_status")
    )

except Exception as e:
    print("MongoDB error:", e)

finally:
    if "client" in globals():
        client.close()