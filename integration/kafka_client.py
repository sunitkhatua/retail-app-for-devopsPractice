"""Kafka adapter. Imported lazily to allow isolated domain tests."""
from integration.settings import kafka_settings
import logging
import time

LOG = logging.getLogger("retailflow.kafka")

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

    def send_batch(self, messages):
        if not messages:
            return []

        results = ["KafkaDeliveryUnconfirmed"] * len(messages)
        enqueue_deadline = time.monotonic() + 5

        for i, (key, payload, correlation_id) in enumerate(messages):

            def delivered(error, message, idx=i):
                results[idx] = (
                    None if error is None
                    else "KafkaDeliveryError"
                )

            while True:
                try:
                    self.producer.produce(
                        self.topic,
                        key=key.encode(),
                        value=payload.encode(),
                        headers={"correlation-id": correlation_id},
                        on_delivery=delivered
                    )
                    break

                except BufferError:
                    remaining = enqueue_deadline - time.monotonic()

                    if remaining <= 0:
                        results[i] = "KafkaBufferFull"
                        break

                    try:
                        self.producer.poll(min(0.1, remaining))
                    except Exception as exc:
                        results[i] = type(exc).__name__
                        break

                except Exception as exc:
                    results[i] = type(exc).__name__
                    break

        try:
            self.producer.flush(25)
        except Exception as exc:
            LOG.warning(
                "Kafka batch flush failed error_type=%s",
                type(exc).__name__
            )

        return list(results)
