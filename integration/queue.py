"""Durable at-least-once queue with lease recovery,
retry, operator replay and partitioned claiming.
"""

import uuid
import zlib
from datetime import datetime, timedelta, timezone

from app.security import timestamp


QUEUE_BUCKET_COUNT = 32


def bucket_for(aggregate_id):
    return (
        zlib.crc32(str(aggregate_id).encode("utf-8"))
        % QUEUE_BUCKET_COUNT
    )


def enqueue(tx, kind, aggregate_id, correlation_id,
            payload, event_id=None):

    event_id = event_id or str(uuid.uuid4())
    now = timestamp()

    tx.insert(
        "message_queue",
        {
            "id": event_id,
            "kind": kind,
            "aggregate_id": aggregate_id,
            "correlation_id": correlation_id,
            "queue_bucket": bucket_for(aggregate_id),
            "payload": payload,
            "status": "PENDING",
            "attempts": 0,
            "next_attempt_at": now,
            "created_at": now,
            "updated_at": now,
            "lease_token": None,
            "lease_until": None,
            "last_error": None
        }
    )

    return event_id


def claim(db, kind, lease_seconds=120):
    now = timestamp()
    token = str(uuid.uuid4())

    until = timestamp(
        datetime.now(timezone.utc)
        + timedelta(seconds=lease_seconds)
    )

    query = {
        "kind": kind,
        "$or": [
            {
                "status": {"$in": ["PENDING", "RETRY"]},
                "next_attempt_at": {"$lte": now}
            },
            {
                "status": "SENDING",
                "lease_until": {"$lte": now}
            }
        ]
    }

    changes = {
        "$set": {
            "status": "SENDING",
            "lease_token": token,
            "lease_until": until,
            "updated_at": now
        },
        "$inc": {"attempts": 1}
    }

    return db.claim_queue_message(query, changes)


def claim_many(db, kind, limit=100,
               lease_seconds=120, buckets=None):

    if not 1 <= limit <= 500:
        raise ValueError("Invalid claim batch size")

    now = timestamp()

    until = timestamp(
        datetime.now(timezone.utc)
        + timedelta(seconds=lease_seconds)
    )

    query = {
        "kind": kind,
        "$or": [
            {
                "status": {"$in": ["PENDING", "RETRY"]},
                "next_attempt_at": {"$lte": now}
            },
            {
                "status": "SENDING",
                "lease_until": {"$lte": now}
            }
        ]
    }

    # Optional queue partition assignment
    if buckets is not None:
        buckets = sorted(set(buckets))

        if not buckets or any(
            not isinstance(bucket, int)
            or bucket < 0
            or bucket >= QUEUE_BUCKET_COUNT
            for bucket in buckets
        ):
            raise ValueError("Invalid queue bucket assignment")

        query["queue_bucket"] = {"$in": buckets}

    changes = {
        "$set": {
            "status": "SENDING",
            "lease_until": until,
            "updated_at": now
        },
        "$inc": {"attempts": 1}
    }

    return db.claim_queue_messages(
        query, changes, limit
    )


def _completion_update(row, error=None,
                       permanent=False, limit=7):

    now = timestamp()

    dead = permanent or row["attempts"] >= limit

    state = (
        "SENT" if error is None
        else "DEAD" if dead
        else "RETRY"
    )

    delay = min(300, 2 ** min(row["attempts"], 8))

    next_at = timestamp(
        datetime.now(timezone.utc)
        + timedelta(seconds=delay)
    )

    query = {
        "id": row["id"],
        "lease_token": row["lease_token"],
        "status": "SENDING"
    }

    changes = {
        "$set": {
            "status": state,
            "next_attempt_at": next_at,
            "last_error": str(error)[:500] if error else None,
            "lease_token": None,
            "lease_until": None,
            "updated_at": now
        }
    }

    return query, changes


def finish(db, row, error=None,
           permanent=False, limit=7):

    query, changes = _completion_update(
        row, error, permanent, limit
    )

    return db.finish_queue_message(query, changes)


def finish_many(db, outcomes):
    updates = [
        _completion_update(row, error=error)
        for row, error in outcomes
    ]

    return db.finish_queue_messages(updates)


def replay(db, event_id):
    return db.run(
        lambda tx: tx.update(
            "message_queue",
            {"id": event_id, "status": "DEAD"},
            {
                "$set": {
                    "status": "PENDING",
                    "attempts": 0,
                    "next_attempt_at": timestamp(),
                    "updated_at": timestamp(),
                    "lease_token": None,
                    "lease_until": None,
                    "last_error": None
                }
            }
        )
    )


def summary(tx):
    return tx.groups(
        "message_queue", "kind", "status"
    )


def list_queue(tx, limit=100, status=None, kind=None):
    query = {}

    if status:
        query["status"] = status

    if kind:
        query["kind"] = kind

    return tx.find(
        "message_queue",
        query,
        [
            "id",
            "kind",
            "aggregate_id",
            "correlation_id",
            "status",
            "attempts",
            "next_attempt_at",
            "last_error",
            "created_at",
            "updated_at"
        ],
        [("created_at", -1)],
        limit=limit
    )


def payload(row):
    return row["payload"]