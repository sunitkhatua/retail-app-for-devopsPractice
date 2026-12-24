import unittest
from unittest.mock import patch

from app.db import index
from integration.queue import claim, enqueue, finish_many
from integration.worker import publish_batch
from integration.kafka_client import KafkaPublisher
from tests.document_backend import make_test_db, cleanup


class FakeProducer:
    def __init__(self, outcomes, block_once=False):
        self.outcomes = outcomes
        self.callbacks = []
        self.flush_calls = 0
        self.poll_calls = 0
        self.block_once = block_once

    def produce(self, topic, key, value, headers, on_delivery):
        if self.block_once:
            self.block_once = False
            raise BufferError("Simulated full buffer")

        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        self.poll_calls += 1

    def flush(self, timeout):
        self.flush_calls += 1

        for callback, outcome in zip(
            self.callbacks, self.outcomes
        ):
            if outcome == "ack":
                callback(None, None)

            elif outcome == "error":
                callback(object(), None)

        return self.outcomes.count("pending")


class FailingPublisher:
    def send_batch(self, messages):
        raise RuntimeError("Simulated transport failure")


class PublisherBatchTests(unittest.TestCase):

    def setUp(self):
        self.db = make_test_db()
        self.addCleanup(cleanup, self.db)

        self.db.initialize({
            "message_queue": [
                index("id", unique=True),
                index("kind", "status", "created_at", "id")
            ]
        })

        self.db.run(lambda tx: [
            enqueue(
                tx,
                "KAFKA_SOURCE",
                f"ORDER-{i}",
                f"CORRELATION-{i}",
                {"quantity": i},
                event_id=f"EVENT-{i}"
            )
            for i in range(3)
        ])

    def make_publisher(self, outcomes, block_once=False):
        publisher = KafkaPublisher.__new__(KafkaPublisher)
        publisher.topic = "retailflow.test"
        publisher.producer = FakeProducer(outcomes, block_once)
        return publisher

    def test_partial_batch_delivery(self):
        publisher = self.make_publisher(
            ["ack", "error", "pending"]
        )

        self.assertTrue(
            publish_batch(
                self.db,
                "KAFKA_SOURCE",
                publisher,
                batch_size=3
            )
        )

        with self.db.transaction() as tx:
            rows = tx.find(
                "message_queue",
                sort=[("id", 1)]
            )

        self.assertEqual(
            [row["status"] for row in rows],
            ["SENT", "RETRY", "RETRY"]
        )

        self.assertIsNone(rows[0]["last_error"])
        self.assertEqual(rows[1]["last_error"], "KafkaDeliveryError")
        self.assertEqual(
            rows[2]["last_error"],
            "KafkaDeliveryUnconfirmed"
        )

        self.assertEqual(publisher.producer.flush_calls, 1)

        self.assertTrue(
            all(row["lease_token"] is None for row in rows)
        )

    def test_batch_transport_failure(self):
        publish_batch(
            self.db,
            "KAFKA_SOURCE",
            FailingPublisher(),
            batch_size=3
        )

        with self.db.transaction() as tx:
            rows = tx.find("message_queue")

        self.assertTrue(
            all(row["status"] == "RETRY" for row in rows)
        )

    def test_producer_buffer_recovery(self):
        publisher = self.make_publisher(
            ["ack"],
            block_once=True
        )

        result = publisher.send_batch([
            ("ORDER-1", '{"quantity":1}', "CORRELATION-1")
        ])

        self.assertEqual(result, [None])
        self.assertEqual(publisher.producer.poll_calls, 1)
        self.assertEqual(publisher.producer.flush_calls, 1)

    def test_bulk_partial_failure_recovery(self):
        publisher = self.make_publisher(
            ["ack", "error", "ack"]
        )

        def fail_after_first_update(updates):
            self.db.finish_queue_message(*updates[0])

            raise RuntimeError(
                "Simulated partial bulk failure"
            )

        with patch.object(
            self.db,
            "finish_queue_messages",
            side_effect=fail_after_first_update
        ):
            self.assertTrue(
                publish_batch(
                    self.db,
                    "KAFKA_SOURCE",
                    publisher,
                    batch_size=3
                )
            )

        with self.db.transaction() as tx:
            rows = tx.find(
                "message_queue",
                sort=[("id", 1)]
            )

        self.assertEqual(
            [row["status"] for row in rows],
            ["SENT", "RETRY", "SENT"]
        )

    def test_bulk_stale_lease_protection(self):
        first = claim(self.db, "KAFKA_SOURCE")
        second = claim(self.db, "KAFKA_SOURCE")

        self.db.run(
            lambda tx: tx.update(
                "message_queue",
                {"id": first["id"]},
                {
                    "$set": {
                        "lease_until": "1970-01-01T00:00:00+00:00"
                    }
                }
            )
        )

        reclaimed = claim(self.db, "KAFKA_SOURCE")

        self.assertEqual(first["id"], reclaimed["id"])

        matched = finish_many(
            self.db,
            [(first, None), (second, None)]
        )

        self.assertEqual(matched, 1)

        with self.db.transaction() as tx:
            row = tx.one(
                "message_queue",
                {"id": first["id"]}
            )

        self.assertEqual(row["status"], "SENDING")
        self.assertEqual(
            row["lease_token"],
            reclaimed["lease_token"]
        )
