import argparse
import json
import os
import time

from app.db import Database


parser = argparse.ArgumentParser()

parser.add_argument("--expected", type=int, default=1000000)
parser.add_argument("--interval", type=int, default=30)
parser.add_argument("--timeout", type=int, default=3600)

args = parser.parse_args()


database_name = os.environ["BENCH_DATABASE"]

if not database_name.startswith("retailflow_bench_"):
    raise RuntimeError("Only benchmark databases are allowed")


db = Database(
    "mongodb://127.0.0.1:27018/?directConnection=true",
    database_name
)

queue = db.database["message_queue"]

started = float(os.environ["BENCH_START_EPOCH"])
initial_conflicts = int(os.environ["BENCH_START_CONFLICTS"])

last_sent = -1
last_progress = time.monotonic()

try:
    while True:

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

        conflicts = (
            stats["metrics"]["operation"]["writeConflicts"]
            - initial_conflicts
        )

        sent = statuses.get("SENT", 0)
        total = sum(statuses.values())

        elapsed = max(0.001, time.time() - started)

        print(json.dumps({
            "elapsed_seconds": round(elapsed, 2),
            "progress_percent": round(
                sent / args.expected * 100, 2
            ),
            "messages_per_second": round(sent / elapsed, 2),
            "write_conflicts": conflicts,
            "queue_status": statuses
        }), flush=True)

        if total != args.expected:
            raise RuntimeError(
                f"Unexpected total message count: {total}"
            )

        if statuses.get("DEAD", 0) > 0:
            raise RuntimeError("DEAD messages detected")

        if sent == args.expected:
            print("BENCHMARK COMPLETE", flush=True)
            break

        if sent > last_sent:
            last_sent = sent
            last_progress = time.monotonic()

        elif time.monotonic() - last_progress > 180:
            raise RuntimeError("No publishing progress for 180 seconds")

        if elapsed > args.timeout:
            raise RuntimeError("Benchmark timeout exceeded")

        time.sleep(args.interval)

finally:
    db.close()