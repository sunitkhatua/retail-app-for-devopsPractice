"""Publish upstream outbox records using bounded,
optionally partitioned batches.
"""

import os
import logging

from integration.kafka_client import KafkaPublisher
from integration.settings import service_db, source_topic
from integration.worker import WorkerLoop, publish_batch
from integration.queue import QUEUE_BUCKET_COUNT


LOG = logging.getLogger(__name__)


def configured_buckets():

    lane_index = os.getenv("PUBLISHER_LANE_INDEX")
    lane_count = os.getenv("PUBLISHER_LANE_COUNT")

    # Backward-compatible unpartitioned processing.
    if lane_index is None and lane_count is None:
        return None

    if lane_index is None or lane_count is None:
        raise ValueError(
            "Both PUBLISHER_LANE_INDEX and "
            "PUBLISHER_LANE_COUNT must be configured"
        )

    lane_index = int(lane_index)
    lane_count = int(lane_count)

    if not 1 <= lane_count <= QUEUE_BUCKET_COUNT:
        raise ValueError("Invalid publisher lane count")

    if not 0 <= lane_index < lane_count:
        raise ValueError("Invalid publisher lane index")

    return [
        bucket
        for bucket in range(QUEUE_BUCKET_COUNT)
        if bucket % lane_count == lane_index
    ]


def main():

    batch_size = int(
        os.getenv("PUBLISHER_BATCH_SIZE", "100")
    )

    if not 1 <= batch_size <= 500:
        raise ValueError(
            "Batch size must be between 1 and 500"
        )

    buckets = configured_buckets()

    db = service_db("upstream")
    publisher = KafkaPublisher(source_topic())

    loop = WorkerLoop("upstream-publisher")

    try:
        loop.run(
            lambda: publish_batch(
                db,
                "KAFKA_SOURCE",
                publisher,
                batch_size=batch_size,
                stop_event=loop.stop,
                buckets=buckets
            )
        )

    finally:
        db.close()


if __name__ == "__main__":
    main()