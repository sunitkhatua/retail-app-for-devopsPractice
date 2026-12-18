"""Publish upstream outbox records to Kafka and mark only acknowledged deliveries SENT."""
import logging
from integration.kafka_client import KafkaPublisher
from integration.settings import service_db, source_topic
from integration.worker import WorkerLoop, publish_one

LOG=logging.getLogger(__name__)


def main():
    db=service_db("upstream")
    publisher=KafkaPublisher(source_topic())
    WorkerLoop("upstream-publisher").run(lambda: publish_one(db,"KAFKA_SOURCE",publisher))


if __name__=="__main__":
    main()
