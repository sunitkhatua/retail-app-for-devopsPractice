"""Kafka adapter. Imported lazily to allow isolated domain tests."""
from integration.settings import kafka_settings


class KafkaPublisher:
    def __init__(self, topic):
        from confluent_kafka import Producer
        config=kafka_settings()
        config.update({"enable.idempotence":True,"acks":"all","message.timeout.ms":20000})
        self.producer=Producer(config)
        self.topic=topic

    def send(self, key, payload, correlation_id):
        result=[]
        def delivered(error,message):
            result.append(error)
        self.producer.produce(self.topic,key=key.encode(),value=payload.encode(),
                              headers={"correlation-id":correlation_id},on_delivery=delivered)
        remaining=self.producer.flush(25)
        if remaining or not result or result[0] is not None:
            raise RuntimeError(f"Kafka delivery not confirmed: {result[0] if result else 'timeout'}")
