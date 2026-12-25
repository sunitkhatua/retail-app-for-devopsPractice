"""Backfill queue buckets for legacy upstream messages."""

import argparse
import os

from pymongo import MongoClient, UpdateOne
from pymongo.write_concern import WriteConcern

from integration.queue import bucket_for, QUEUE_BUCKET_COUNT


DATABASE_NAME = "retailflow_upstream"
COLLECTION_NAME = "message_queue"
BATCH_SIZE = 1000


def migrate(apply=False):
    uri = os.environ["MIGRATION_MONGODB_URI"]

    client = MongoClient(
        uri,
        serverSelectionTimeoutMS=5000,
    )

    try:
        client.admin.command("ping")

        database = client[DATABASE_NAME]

        if COLLECTION_NAME not in database.list_collection_names():
            raise RuntimeError("Target collection does not exist")

        collection = database[COLLECTION_NAME].with_options(
            write_concern=WriteConcern("majority")
        )

        missing_filter = {
            "queue_bucket": {"$exists": False}
        }

        total = collection.count_documents({})
        missing = collection.count_documents(missing_filter)

        invalid = collection.count_documents({
            **missing_filter,
            "aggregate_id": {"$not": {"$type": "string"}},
        })

        print(f"Database: {DATABASE_NAME}")
        print(f"Collection: {COLLECTION_NAME}")
        print(f"Total records: {total}")
        print(f"Missing buckets: {missing}")
        print(f"Invalid aggregate IDs: {invalid}")
        print(f"Number of buckets: {QUEUE_BUCKET_COUNT}")

        if invalid:
            raise RuntimeError(
                "Invalid aggregate IDs found. Migration stopped."
            )

        if not apply:
            print("DRY RUN COMPLETE. No records modified.")
            return

        migrated = 0

        while True:
            rows = list(
                collection.find(
                    missing_filter,
                    {"_id": 1, "aggregate_id": 1},
                ).limit(BATCH_SIZE)
            )

            if not rows:
                break

            updates = [
                UpdateOne(
                    {
                        "_id": row["_id"],
                        "queue_bucket": {"$exists": False},
                    },
                    {
                        "$set": {
                            "queue_bucket": bucket_for(
                                row["aggregate_id"]
                            )
                        }
                    },
                )
                for row in rows
            ]

            result = collection.bulk_write(
                updates,
                ordered=False,
            )

            if result.modified_count == 0:
                raise RuntimeError("Migration made no progress")

            migrated += result.modified_count

            print(f"Migrated {migrated}/{missing} records")

        remaining = collection.count_documents(missing_filter)
        final_total = collection.count_documents({})

        print(f"Records migrated: {migrated}")
        print(f"Remaining missing buckets: {remaining}")
        print(f"Total records after migration: {final_total}")

        if remaining != 0 or final_total != total:
            raise RuntimeError("Migration verification failed")

        print("MIGRATION COMPLETE")

    finally:
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply migration. Default mode is read-only.",
    )

    args = parser.parse_args()

    migrate(apply=args.apply)