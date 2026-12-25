"""Collection and index definitions for separate service-owned databases."""

from app.db import index


QUEUE_SCHEMA = {
    "message_queue": [
        # Unique event identification
        index("id", unique=True),

        # Existing queue indexes
        index("kind", "status", "next_attempt_at"),
        index("kind", "status", "lease_until"),
        index("correlation_id"),
        index(("created_at", -1)),
        index("kind", "status", "created_at", "id"),

        # Partition-aware publisher indexes
        index("kind", "queue_bucket", "status", "created_at", "id"),
        index("kind", "queue_bucket", "status", "next_attempt_at"),
        index("kind", "queue_bucket", "status", "lease_until"),
    ]
}


CORE_SCHEMA = {
    "inbox": [
        index("receipt_id", unique=True),
        index(
            "event_id",
            unique=True,
            partialFilterExpression={
                "event_id": {"$type": "string"}
            },
        ),
        index("topic", "partition_id", "kafka_offset", unique=True),
        index("status", ("received_at", -1)),
        index("correlation_id"),
        index(("received_at", -1)),
    ],

    "external_orders": [
        index("source", "external_order_id", unique=True),
        index("order_id", unique=True),
        index("correlation_id"),
    ],

    **QUEUE_SCHEMA,
}


UPSTREAM_SCHEMA = {
    "purchase_orders": [
        index("external_order_id", unique=True),
        index("event_id", unique=True),
        index(("created_at", -1)),
    ],

    **QUEUE_SCHEMA,
}


DOWNSTREAM_SCHEMA = {
    "delivery_receipts": [
        index("event_id", unique=True),
        index("order_id", "version"),
        index(("received_at", -1)),
        index("correlation_id"),
    ],

    "received_orders": [
        index("order_id", unique=True),
        index(("updated_at", -1)),
    ],
}