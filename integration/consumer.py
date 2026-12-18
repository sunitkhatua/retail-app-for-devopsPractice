"""Kafka consumer: commit offsets only after a durable inbox outcome."""
import logging
import os
import signal
import threading
from app.config import Settings
from integration.core import ingest
from integration.settings import kafka_settings, source_topic

LOG=logging.getLogger("retailflow.consumer")


def main():
    from confluent_kafka import Consumer, KafkaError
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,lambda *_:stop.set())
    config=kafka_settings()
    config.update({"group.id":os.getenv("KAFKA_CONSUMER_GROUP","retailflow-core-v1"),
                   "enable.auto.commit":False,"enable.auto.offset.store":False,"auto.offset.reset":"earliest"})
    consumer=Consumer(config)
    db=Settings.from_env().database()
    consumer.subscribe([source_topic()])
    try:
        while not stop.is_set():
            message=consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code()!=KafkaError._PARTITION_EOF:
                    LOG.warning("Kafka consumer error: %s",message.error().code())
                continue
            try:
                result=ingest(db,message.topic(),message.partition(),message.offset(),message.value())
                consumer.commit(message=message,asynchronous=False)
                LOG.info("topic=%s partition=%s offset=%s outcome=%s correlation=%s",message.topic(),message.partition(),message.offset(),result["outcome"],result["correlation_id"])
            except Exception:
                # Exit instead of polling later offsets after an unprocessed message.
                # Supervisor restarts and Kafka redelivers from the last committed offset.
                LOG.exception("Uncommitted event; worker exiting to preserve processing order")
                raise
    finally:
        consumer.close()


if __name__=="__main__":
    main()
