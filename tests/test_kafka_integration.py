"""Integration tests using a dedicated real Kafka broker."""

import json
import os
import time
import unittest
import uuid

from unittest.mock import patch

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from integration.kafka_client import KafkaPublisher
from integration.queue import (
    QUEUE_BUCKET_COUNT,
    bucket_for,
    enqueue,
)
from integration.schema import QUEUE_SCHEMA
from integration.worker import publish_batch

from tests.document_backend import make_test_db, cleanup


BOOTSTRAP_SERVERS = os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS")


@unittest.skipUnless(
    BOOTSTRAP_SERVERS,
    "Dedicated Kafka integration broker not configured",
)
class KafkaIntegrationTests(unittest.TestCase):

    def setUp(self):

        # Restrict this test to our dedicated local CI broker.
        if BOOTSTRAP_SERVERS != "127.0.0.1:19092":
            self.fail(
                "Kafka tests require the dedicated test broker "
                "at 127.0.0.1:19092"
            )

        self.db = make_test_db()
        self.addCleanup(cleanup, self.db)

        self.db.initialize(QUEUE_SCHEMA)

        run_id = uuid.uuid4().hex

        self.topic = f"retailflow-ci-{run_id}"
        self.group_id = f"retailflow-ci-group-{run_id}"

        self.admin = AdminClient({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "security.protocol": "PLAINTEXT",
        })

        # Create an isolated topic with three partitions.
        futures = self.admin.create_topics(
            [
                NewTopic(
                    self.topic,
                    num_partitions=3,
                    replication_factor=1,
                )
            ],
            operation_timeout=15,
            request_timeout=30,
        )

        futures[self.topic].result(timeout=35)

        self.addCleanup(self.delete_test_topic)

    def delete_test_topic(self):

        futures = self.admin.delete_topics(
            [self.topic],
            operation_timeout=10,
            request_timeout=15,
        )

        futures[self.topic].result(timeout=20)

    def test_partitioned_batch_publish_and_consume(self):

        expected = {}

        # Prepare 12 synthetic business events.
        for i in range(12):

            aggregate_id = f"CI-ORDER-{i:03d}"
            event_id = f"CI-EVENT-{i:03d}"
            correlation_id = f"CI-CORRELATION-{i:03d}"

            expected[aggregate_id] = {
                "event_id": event_id,
                "correlation_id": correlation_id,
                "payload": {
                    "event_id": event_id,
                    "quantity": i + 1,
                },
            }

        # Store synthetic messages in the test outbox.
        def seed_queue(tx):

            for aggregate_id, data in expected.items():

                enqueue(
                    tx,
                    "KAFKA_SOURCE",
                    aggregate_id,
                    data["correlation_id"],
                    data["payload"],
                    event_id=data["event_id"],
                )

        self.db.run(seed_queue)

        # Use the actual application Kafka publisher.
        with patch.dict(os.environ, {
            "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP_SERVERS,
            "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
            "KAFKA_SASL_MECHANISM": "",
            "KAFKA_SASL_USERNAME": "",
            "KAFKA_SASL_PASSWORD": "",
            "KAFKA_SSL_CA_LOCATION": "",
        }):

            publisher = KafkaPublisher(self.topic)

        # Exercise all three publisher lanes.
        for lane in range(3):

            buckets = [
                bucket
                for bucket in range(QUEUE_BUCKET_COUNT)
                if bucket % 3 == lane
            ]

            self.assertTrue(
                publish_batch(
                    self.db,
                    "KAFKA_SOURCE",
                    publisher,
                    batch_size=100,
                    buckets=buckets,
                )
            )

            # Verify that only processed lanes are marked SENT.
            with self.db.transaction() as tx:
                rows = tx.find("message_queue")

            self.assertEqual(len(rows), 12)

            for row in rows:

                expected_bucket = bucket_for(row["aggregate_id"])

                self.assertEqual(
                    row["queue_bucket"],
                    expected_bucket,
                )

                expected_status = (
                    "SENT"
                    if expected_bucket % 3 <= lane
                    else "PENDING"
                )

                self.assertEqual(
                    row["status"],
                    expected_status,
                )

        # Verify final queue completion.
        with self.db.transaction() as tx:
            rows = tx.find("message_queue")

        for row in rows:

            self.assertEqual(row["status"], "SENT")
            self.assertEqual(row["attempts"], 1)
            self.assertIsNone(row["last_error"])
            self.assertIsNone(row["lease_token"])
            self.assertIsNone(row["lease_until"])

        # Create a real Kafka consumer.
        consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "security.protocol": "PLAINTEXT",
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        })

        self.addCleanup(consumer.close)

        consumer.subscribe([self.topic])

        received = {}
        offsets = {}

        deadline = time.monotonic() + 45

        # Consume and validate all expected messages.
        while (
            len(received) < len(expected)
            and time.monotonic() < deadline
        ):

            message = consumer.poll(1)

            if message is None:
                continue

            if message.error():
                self.fail(str(message.error()))

            key = message.key().decode("utf-8")
            payload = json.loads(message.value())
            headers = dict(message.headers() or [])

            self.assertIn(key, expected)
            self.assertNotIn(
                key,
                received,
                "Duplicate message received",
            )

            self.assertEqual(
                payload,
                expected[key]["payload"],
            )

            self.assertEqual(
                headers.get("correlation-id"),
                expected[key]["correlation_id"].encode("utf-8"),
            )

            received[key] = payload

            partition = message.partition()

            offsets[partition] = max(
                offsets.get(partition, 0),
                message.offset() + 1,
            )

        self.assertEqual(
            set(received),
            set(expected),
            "Not all expected Kafka messages were received",
        )

        # Verify exact record count across Kafka partitions.
        total_records = 0

        for partition in range(3):

            low, high = consumer.get_watermark_offsets(
                TopicPartition(self.topic, partition),
                timeout=10,
            )

            self.assertEqual(low, 0)

            total_records += high - low

            self.assertEqual(
                offsets.get(partition, 0),
                high,
            )

        self.assertEqual(total_records, 12)

        # Commit offsets only after message validation.
        commit_offsets = [
            TopicPartition(self.topic, partition, offset)
            for partition, offset in offsets.items()
        ]

        result = consumer.commit(
            offsets=commit_offsets,
            asynchronous=False,
        )

        self.assertIsNotNone(result)

        for partition in result:
            self.assertIsNone(partition.error)

        # Read committed offsets back from Kafka.
        committed = consumer.committed(
            commit_offsets,
            timeout=10,
        )

        self.assertEqual(
            {
                partition.partition: partition.offset
                for partition in committed
            },
            offsets,
        )

        print("\nReal Kafka integration results:")
        print("Messages published:", len(expected))
        print("Messages consumed:", len(received))
        print("Kafka records:", total_records)
        print("All publisher lanes verified")
        print("Payload and correlation headers verified")
        print("Consumer offsets committed successfully")


if __name__ == "__main__":
    unittest.main()