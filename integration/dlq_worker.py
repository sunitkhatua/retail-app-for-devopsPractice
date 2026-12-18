from app.config import Settings
from integration.kafka_client import KafkaPublisher
from integration.settings import dead_topic
from integration.worker import WorkerLoop, publish_one


def main():
    db=Settings.from_env().database()
    publisher=KafkaPublisher(dead_topic())
    WorkerLoop("core-dlq-publisher").run(lambda:publish_one(db,"KAFKA_DLQ",publisher))


if __name__=="__main__":
    main()
