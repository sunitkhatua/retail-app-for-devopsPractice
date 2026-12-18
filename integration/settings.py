import os
from app.db import Database


def service_db(service):
    from app.config import DEFAULT_MONGODB_URI
    prefix = service.upper()
    uri = os.getenv(prefix+"_MONGODB_URI", os.getenv("MONGODB_URI", DEFAULT_MONGODB_URI))
    return Database(uri, os.getenv(prefix+"_MONGODB_DATABASE", f"retailflow_{service}"))


def env_required(name):
    value=os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} must be configured")
    return value


def kafka_settings():
    options = {"bootstrap.servers":env_required("KAFKA_BOOTSTRAP_SERVERS"),
               "security.protocol":os.getenv("KAFKA_SECURITY_PROTOCOL","PLAINTEXT")}
    for env,key in [("KAFKA_SASL_MECHANISM","sasl.mechanism"),
                    ("KAFKA_SASL_USERNAME","sasl.username"),
                    ("KAFKA_SASL_PASSWORD","sasl.password"),
                    ("KAFKA_SSL_CA_LOCATION","ssl.ca.location")]:
        if os.getenv(env):
            options[key]=os.environ[env]
    return options


def source_topic():
    return os.getenv("KAFKA_SOURCE_TOPIC","retail.orders.v1")


def dead_topic():
    return os.getenv("KAFKA_DLQ_TOPIC","retail.orders.dlq.v1")
