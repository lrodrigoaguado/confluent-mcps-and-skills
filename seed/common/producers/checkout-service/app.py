"""checkout-service: publishes a PaymentEvent for every completed web checkout."""
import json
import os
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = os.getenv("PAYMENTS_TOPIC", "payments.raw")

FIRST_NAMES = ["ana", "ben", "carla", "dev", "elena", "farid", "grace", "hiro", "ines", "jon"]
DOMAINS = ["example.com", "mail.test", "shop.example"]
MERCHANTS = ["m-1001", "m-1002", "m-1003", "m-2001", "m-2002"]


@dataclass
class PaymentEvent:
    payment_id: str
    amount: float
    currency: str
    email: str
    card_number: str
    merchant_id: str
    event_time: str
    source: str = "checkout-service"


def next_payment() -> PaymentEvent:
    big = random.random() < 0.08
    return PaymentEvent(
        payment_id=str(uuid.uuid4()),
        amount=round(random.uniform(10_000, 25_000) if big else random.uniform(5, 900), 2),
        currency="EUR",
        email=f"{random.choice(FIRST_NAMES)}{random.randint(1, 999)}@{random.choice(DOMAINS)}",
        card_number="4" + "".join(random.choices("0123456789", k=15)),
        merchant_id=random.choice(MERCHANTS),
        event_time=datetime.now(timezone.utc).isoformat(),
    )


def kafka_connection() -> dict:
    """Kafka connection settings, from the environment (the platform injects them)."""
    conf = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")}
    if os.getenv("KAFKA_SASL_USERNAME"):
        conf.update({
            "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
            "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
            "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
        })
    return conf


def main() -> None:
    producer = Producer({
        **kafka_connection(),
        "client.id": "checkout-service",
    })
    while True:
        event = next_payment()
        producer.produce(TOPIC, key=event.payment_id, value=json.dumps(asdict(event)))
        producer.poll(0)
        time.sleep(1)


if __name__ == "__main__":
    main()
