import os
import unittest

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

from app.db import index
from integration.queue import (
    enqueue,
    claim_many,
    bucket_for,
    QUEUE_BUCKET_COUNT
)
from upstream.worker import configured_buckets
from tests.document_backend import make_test_db, cleanup


class LaneConfigurationTests(unittest.TestCase):

    def test_lane_assignments_cover_all_buckets(self):

        assignments = []

        for lane in range(3):
            with patch.dict(os.environ, {
                "PUBLISHER_LANE_INDEX": str(lane),
                "PUBLISHER_LANE_COUNT": "3"
            }):
                assignments.append(configured_buckets())

        combined = [
            bucket
            for assignment in assignments
            for bucket in assignment
        ]

        self.assertCountEqual(
            combined,
            list(range(QUEUE_BUCKET_COUNT))
        )

        self.assertEqual(
            len(combined),
            len(set(combined))
        )

    def test_unpartitioned_default(self):

        with patch.dict(os.environ):
            os.environ.pop("PUBLISHER_LANE_INDEX", None)
            os.environ.pop("PUBLISHER_LANE_COUNT", None)

            self.assertIsNone(configured_buckets())

    def test_invalid_lane_configuration(self):

        with patch.dict(os.environ, {
            "PUBLISHER_LANE_INDEX": "3",
            "PUBLISHER_LANE_COUNT": "3"
        }):
            with self.assertRaises(ValueError):
                configured_buckets()

    def test_deterministic_bucket_assignment(self):

        for i in range(100):
            aggregate_id = f"ORDER-{i}"

            first = bucket_for(aggregate_id)
            second = bucket_for(aggregate_id)

            self.assertEqual(first, second)

            self.assertTrue(
                0 <= first < QUEUE_BUCKET_COUNT
            )


class QueuePartitioningTests(unittest.TestCase):

    def setUp(self):

        self.db = make_test_db()
        self.addCleanup(cleanup, self.db)

        self.db.initialize({
            "message_queue": [
                index("id", unique=True),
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

    def test_concurrent_partitioned_claiming(self):

        total_messages = 320
        worker_count = 3

        expected_ids = self.db.run(
            lambda tx: [
                enqueue(
                    tx,
                    "KAFKA_SOURCE",
                    f"ORDER-{i}",
                    f"CORRELATION-{i}",
                    {"quantity": i}
                )
                for i in range(total_messages)
            ]
        )

        barrier = Barrier(worker_count)

        def worker(lane):

            assigned_buckets = [
                bucket
                for bucket in range(QUEUE_BUCKET_COUNT)
                if bucket % worker_count == lane
            ]

            barrier.wait(timeout=20)

            claimed = []

            while True:

                rows = claim_many(
                    self.db,
                    "KAFKA_SOURCE",
                    limit=25,
                    lease_seconds=600,
                    buckets=assigned_buckets
                )

                if not rows:
                    break

                for row in rows:
                    self.assertIn(
                        row["queue_bucket"],
                        assigned_buckets
                    )

                    self.assertEqual(row["attempts"], 1)

                    claimed.append(row)

            return claimed

        with ThreadPoolExecutor(
            max_workers=worker_count
        ) as pool:

            results = list(
                pool.map(worker, range(worker_count))
            )

        rows = [
            row
            for batch in results
            for row in batch
        ]

        self.assertCountEqual(
            [row["id"] for row in rows],
            expected_ids
        )

        self.assertEqual(
            len({row["lease_token"] for row in rows}),
            total_messages
        )

        print(f"\nTotal claimed: {len(rows)}")

        print(
            f"Unique messages: "
            f"{len({row['id'] for row in rows})}"
        )

        print(
            f"Lane distribution: "
            f"{[len(batch) for batch in results]}"
        )