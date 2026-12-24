"""Common cooperative worker shutdown and queue publishing."""

import logging
import signal
import threading
import time

from integration.contracts import canonical
from integration.queue import claim, claim_many, finish, finish_many


LOG = logging.getLogger("retailflow.worker")


class WorkerLoop:

    def __init__(self, name):
        self.stop = threading.Event()
        self.name = name

    def run(self, tick):
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(message)s"
        )

        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: self.stop.set())

        LOG.info("%s starting", self.name)

        while not self.stop.is_set():
            try:
                if not tick():
                    self.stop.wait(1)

            except Exception:
                LOG.exception("%s iteration failed", self.name)
                self.stop.wait(2)

        LOG.info("%s stopped", self.name)


def publish_one(db, kind, publisher):
    row = claim(db, kind)

    if not row:
        return False

    try:
        publisher.send(
            row["aggregate_id"],
            canonical(row["payload"]),
            row["correlation_id"]
        )

    except Exception as exc:
        LOG.warning(
            "Publish attempt failed event=%s attempt=%s error_type=%s",
            row["id"],
            row["attempts"],
            type(exc).__name__
        )

        finish(db, row, error=type(exc).__name__)

    else:
        finish(db, row)

        LOG.info(
            "Published event=%s correlation=%s",
            row["id"],
            row["correlation_id"]
        )

    return True


def publish_batch(
    db,
    kind,
    publisher,
    batch_size=100,
    stop_event=None,
    buckets=None
):

    if not 1 <= batch_size <= 500:
        raise ValueError("Batch size must be between 1 and 500")

    rows = []

    # Claim only messages from the assigned queue buckets.
    for attempt in range(3):

        if stop_event is not None and stop_event.is_set():
            break

        rows = claim_many(
            db,
            kind,
            limit=batch_size,
            buckets=buckets
        )

        if rows:
            break

        if attempt < 2:
            time.sleep(0.02)

    if not rows:
        return False

    messages = []
    valid_rows = []
    outcomes = []

    # Prepare Kafka messages.
    for row in rows:
        try:
            messages.append((
                row["aggregate_id"],
                canonical(row["payload"]),
                row["correlation_id"]
            ))

            valid_rows.append(row)

        except Exception as exc:
            outcomes.append(
                (row, type(exc).__name__)
            )

    # Publish messages asynchronously in one batch.
    if messages:
        try:
            results = publisher.send_batch(messages)

            if len(results) != len(messages):
                results = [
                    "KafkaBatchResultMismatch"
                ] * len(messages)

        except Exception as exc:
            results = [
                type(exc).__name__
            ] * len(messages)

        outcomes.extend(zip(valid_rows, results))

    # Calculate broker delivery results.
    broker_acked = sum(
        error is None for _, error in outcomes
    )

    broker_failed = len(outcomes) - broker_acked

    matched = 0
    unmatched = 0
    completion_errors = 0
    bulk_uncertain = False

    # Complete messages using a MongoDB bulk operation.
    try:
        matched = finish_many(db, outcomes)
        unmatched = len(outcomes) - matched

    except Exception as exc:
        bulk_uncertain = True

        LOG.warning(
            "Bulk completion failed error_type=%s; "
            "falling back to individual updates",
            type(exc).__name__
        )

        for row, error in outcomes:
            try:
                if finish(db, row, error=error):
                    matched += 1
                else:
                    unmatched += 1

            except Exception as exc:
                completion_errors += 1

                LOG.warning(
                    "Completion failed event=%s error_type=%s",
                    row["id"],
                    type(exc).__name__
                )

    LOG.info(
        "Batch completed buckets=%s claimed=%s "
        "broker_acked=%s broker_failed=%s "
        "db_matched=%s db_unmatched=%s "
        "completion_errors=%s bulk_uncertain=%s",
        buckets if buckets is not None else "ALL",
        len(rows),
        broker_acked,
        broker_failed,
        matched,
        unmatched,
        completion_errors,
        bulk_uncertain
    )

    return True