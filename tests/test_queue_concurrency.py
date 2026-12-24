import unittest
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from app.db import index
from integration.queue import enqueue, claim, claim_many, finish
from tests.document_backend import make_test_db, cleanup


class QueueConcurrencyTests(unittest.TestCase):

    def setUp(self):
        self.db = make_test_db()
        self.addCleanup(cleanup, self.db)

        self.db.initialize({
            "message_queue": [
                index("id", unique=True),
                index("kind", "status", "created_at", "id"),
                index("kind", "status", "next_attempt_at"),
                index("kind", "status", "lease_until")
            ]
        })

    def test_concurrent_workers_claim_unique_messages(self):
        total_messages = 200
        workers = 8

        expected_ids = self.db.run(
            lambda tx: [
                enqueue(
                    tx,
                    "KAFKA_SOURCE",
                    f"ORDER-{i}",
                    f"CORRELATION-{i}",
                    {"number": i}
                )
                for i in range(total_messages)
            ]
        )

        barrier = Barrier(workers)

        def worker():
            barrier.wait(timeout=20)
            claimed = []

            while True:
                row = claim(
                    self.db,
                    "KAFKA_SOURCE",
                    lease_seconds=600
                )

                if row is None:
                    break

                claimed.append(row)

            return claimed

        with ThreadPoolExecutor(max_workers=workers) as pool:
            batches = list(
                pool.map(lambda _: worker(), range(workers))
            )

        rows = [
            row
            for batch in batches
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

        self.assertTrue(
            all(row["attempts"] == 1 for row in rows)
        )

        print(f"\nTotal claimed: {len(rows)}")
        print(f"Unique messages: {len({r['id'] for r in rows})}")
        print(f"Worker distribution: {[len(b) for b in batches]}")

    def test_stale_worker_cannot_finish_reclaimed_message(self):
        event_id = self.db.run(
            lambda tx: enqueue(
                tx,
                "KAFKA_SOURCE",
                "ORDER-001",
                "CORRELATION-001",
                {"quantity": 1}
            )
        )

        first = claim(self.db, "KAFKA_SOURCE")

        self.db.run(
            lambda tx: tx.update(
                "message_queue",
                {"id": event_id},
                {
                    "$set": {
                        "lease_until": "1970-01-01T00:00:00+00:00"
                    }
                }
            )
        )

        second = claim(self.db, "KAFKA_SOURCE")

        self.assertEqual(first["id"], second["id"])

        self.assertNotEqual(
            first["lease_token"],
            second["lease_token"]
        )

        self.assertFalse(finish(self.db, first))
        self.assertTrue(finish(self.db, second))

        with self.db.transaction() as tx:
            row = tx.one(
                "message_queue",
                {"id": event_id}
            )

        self.assertEqual(row["status"], "SENT")
        self.assertEqual(row["attempts"], 2)
        self.assertIsNone(row["lease_token"])

    def test_concurrent_batch_claiming(self):
        total_messages = 500
        workers = 8
        batch_size = 25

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

        barrier = Barrier(workers)

        def worker():
            barrier.wait(timeout=20)

            claimed = []
            empty_attempts = 0

            while empty_attempts < 5:
                rows = claim_many(
                    self.db,
                    "KAFKA_SOURCE",
                    limit=batch_size,
                    lease_seconds=600
                )

                if not rows:
                    empty_attempts += 1
                    time.sleep(0.02)
                    continue

                empty_attempts = 0
                claimed.extend(rows)

            return claimed

        with ThreadPoolExecutor(max_workers=workers) as pool:
            batches = list(
                pool.map(lambda _: worker(), range(workers))
            )

        rows = [
            row
            for batch in batches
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

        self.assertTrue(
            all(row["attempts"] == 1 for row in rows)
        )

        print(f"\nTotal claimed: {len(rows)}")
        print(f"Unique messages: {len({r['id'] for r in rows})}")
        print(f"Worker distribution: {[len(b) for b in batches]}")

    def test_batch_claim_eligibility(self):

        def seed(tx):
            for event_id in [
                "PENDING",
                "RETRY-DUE",
                "RETRY-FUTURE",
                "LEASE-EXPIRED",
                "LEASE-ACTIVE",
                "COMPLETED"
            ]:
                enqueue(
                    tx,
                    "KAFKA_SOURCE",
                    event_id,
                    event_id,
                    {"quantity": 1},
                    event_id=event_id
                )

            configurations = {
                "RETRY-DUE": {
                    "status": "RETRY",
                    "attempts": 1,
                    "next_attempt_at": "1970-01-01T00:00:00+00:00"
                },
                "RETRY-FUTURE": {
                    "status": "RETRY",
                    "next_attempt_at": "9999-12-31T00:00:00+00:00"
                },
                "LEASE-EXPIRED": {
                    "status": "SENDING",
                    "attempts": 1,
                    "lease_token": "expired-token",
                    "lease_until": "1970-01-01T00:00:00+00:00"
                },
                "LEASE-ACTIVE": {
                    "status": "SENDING",
                    "lease_token": "active-token",
                    "lease_until": "9999-12-31T00:00:00+00:00"
                },
                "COMPLETED": {
                    "status": "SENT"
                }
            }

            for event_id, changes in configurations.items():
                tx.update(
                    "message_queue",
                    {"id": event_id},
                    {"$set": changes}
                )

        self.db.run(seed)

        rows = claim_many(
            self.db,
            "KAFKA_SOURCE",
            limit=10
        )

        claimed = {
            row["id"]: row
            for row in rows
        }

        self.assertEqual(
            set(claimed),
            {"PENDING", "RETRY-DUE", "LEASE-EXPIRED"}
        )

        self.assertEqual(
            claimed["RETRY-DUE"]["attempts"],
            2
        )

        self.assertNotEqual(
            claimed["LEASE-EXPIRED"]["lease_token"],
            "expired-token"
        )