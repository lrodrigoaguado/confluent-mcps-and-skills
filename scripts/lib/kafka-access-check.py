"""Connects to the external Kafka listener as an outsider would, first without credentials, then as
fraud-app (password in the KAFKA_SASL_PASSWORD environment variable, never on the command line).
Prints one word per attempt: CONNECTED or REFUSED. Run by deploy.sh with the producers' venv."""
import os
from confluent_kafka.admin import AdminClient


def attempt(extra):
    conf = {"bootstrap.servers": "127.0.0.1:30092", "socket.timeout.ms": 8000, "log_level": 0, **extra}
    try:
        AdminClient(conf).list_topics(timeout=8)
        return "CONNECTED"
    except Exception:
        return "REFUSED"


sasl = {"security.protocol": "SASL_PLAINTEXT", "sasl.mechanisms": "PLAIN",
        "sasl.username": "fraud-app", "sasl.password": os.environ["KAFKA_SASL_PASSWORD"]}
print(attempt({}), attempt(sasl))
