import argparse
import json
import os
import time

from collections import Counter
from app.db import Database, index
from app.security import timestamp
from integration.queue import bucket_for, QUEUE_BUCKET_COUNT


database_name = os.environ["BENCH_DATABASE"]

if not database_name.startswith("retailflow_bench_"):
    raise RuntimeError("Only benchmark databases are allowed")


db = Database(
    "mongodb://127.0.0.1:27018/?directConnection=true",
    database_name
)

queue = db.database["message_queue"]


def seed(count):

    if count <= 0:
        raise ValueError("Message count must be positive")

    if database_name in db.client.list_database_names():
        raise RuntimeError("Benchmark database already exists")

    db.initialize({
        "message_queue": [
            index("id", unique=True),

            # Existing unpartitioned indexes
            index("kind", "status", "created_at", "id"),
            index("kind", "status", "next_attempt_at"),
            index("kind", "status", "lease_until"),
            index("correlation_id"),
            index(("created_at", -1)),

            # Partition-aware indexes
            index(
                "kind", "queue_bucket",
                "status", "created_at", "id"
            ),
            index(
                "kind", "queue_bucket",
                "status", "next_attempt_at"
            ),
            index(
                "kind", "queue_bucket",
                "status", "lease_until"
            )
        ]
    })

    now = timestamp()

    insert_batch_size = 10000
    bucket_counts = Counter()

    # Insert in chunks to avoid creating a huge list in memory.
    for start in range(0, count, insert_batch_size):

        messages = []

        for i in range(
            start,
            min(start + insert_batch_size, count)
        ):

            aggregate_id = f"ORDER-{i:06d}"
            queue_bucket = bucket_for(aggregate_id)

            bucket_counts[queue_bucket] += 1

            messages.append({
                "id": f"EVENT-{i:06d}",
                "kind": "KAFKA_SOURCE",
                "aggregate_id": aggregate_id,
                "correlation_id": f"CORRELATION-{i:06d}",
                "queue_bucket": queue_bucket,

                "payload": {
                    "sequence": i,
                    "benchmark": True,
                    "data": "x" * 512
                },

                "status": "PENDING",
                "attempts": 0,
                "next_attempt_at": now,
                "created_at": now,
                "updated_at": now,
                "lease_token": None,
                "lease_until": None,
                "last_error": None
            })

        queue.insert_many(messages)

        print(
            f"Inserted {min(start + insert_batch_size, count)}"
            f"/{count} messages"
        )

    print(f"Created {count} messages in {database_name}")
    print(f"Number of queue buckets: {QUEUE_BUCKET_COUNT}")

    print(json.dumps({
        "bucket_distribution": dict(
            sorted(bucket_counts.items())
        )
    }, indent=2))


def snapshot():

    # Obtain consistent queue counts at a point in time.
    with db.client.start_session(snapshot=True) as session:

        statuses = {
            row["_id"]: row["count"]
            for row in queue.aggregate([
                {
                    "$match": {
                        "kind": "KAFKA_SOURCE"
                    }
                },
                {
                    "$group": {
                        "_id": "$status",
                        "count": {"$sum": 1}
                    }
                }
            ], session=session)
        }

    stats = db.client.admin.command("serverStatus")

    return {
        "statuses": statuses,
        "conflicts": stats["metrics"]["operation"]["writeConflicts"]
    }


def measure(seconds):

    if seconds <= 0:
        raise ValueError("Measurement duration must be positive")

    before = snapshot()
    started = time.monotonic()

    time.sleep(seconds)

    after = snapshot()
    elapsed = time.monotonic() - started

    published = (
        after["statuses"].get("SENT", 0)
        - before["statuses"].get("SENT", 0)
    )

    conflicts = (
        after["conflicts"]
        - before["conflicts"]
    )

    print(json.dumps({
        "image": os.getenv("BENCH_IMAGE"),
        "database": database_name,
        "batch_size": os.getenv("BENCH_BATCH_SIZE", "100"),

        "elapsed_seconds": round(elapsed, 2),

        "published": published,
        "messages_per_second": round(
            published / elapsed, 2
        ),

        "new_write_conflicts": conflicts,
        "conflicts_per_second": round(
            conflicts / elapsed, 2
        ),

        "queue_status_before": before["statuses"],
        "queue_status_after": after["statuses"],

        "backlog_exhausted": (
            after["statuses"].get("PENDING", 0) == 0
        )
    }, indent=2))


parser = argparse.ArgumentParser()

parser.add_argument(
    "mode",
    choices=["seed", "measure"]
)

parser.add_argument(
    "--count",
    type=int,
    default=5000
)

parser.add_argument(
    "--seconds",
    type=int,
    default=30
)

args = parser.parse_args()

try:
    if args.mode == "seed":
        seed(args.count)
    else:
        measure(args.seconds)

finally:
    db.close()