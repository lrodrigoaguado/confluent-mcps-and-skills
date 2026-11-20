"""partner-api: ingests payments reported by partner marketplaces in batches."""
import json
import os
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = os.getenv("PAYMENTS_TOPIC", "payments.raw")

PARTNERS = {"m-4001": "marketplace-a", "m-4002": "marketplace-b", "m-4003": "marketplace-c"}


@dataclass
class PaymentEvent:
    payment_id: str
    amount: float
    currency: str
    email: str
    card_number: str
    merchant_id: str
    event_time: str
    source: str = "partner-api"


def partner_batch(size: int) -> list[PaymentEvent]:
    events = []
    for _ in range(size):
        merchant = random.choice(list(PARTNERS))
        big = random.random() < 0.08
        events.append(PaymentEvent(
            payment_id=str(uuid.uuid4()),
            amount=round(random.uniform(10_000, 20_000) if big else random.uniform(20, 2_000), 2),
            currency="EUR",
            email=f"buyer{random.randint(1000, 9999)}@{PARTNERS[merchant]}.test",
            card_number="3" + "".join(random.choices("0123456789", k=14)),
            merchant_id=merchant,
            event_time=datetime.now(timezone.utc).isoformat(),
        ))
    return events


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
        "client.id": "partner-api",
        "acks": "1",  # partner batches are large: don't wait for every replica
    })
    while True:
        for event in partner_batch(random.randint(1, 4)):
            producer.produce(TOPIC, key=event.payment_id, value=json.dumps(asdict(event)))
        producer.poll(0)
        time.sleep(2)


if __name__ == "__main__":
    main()
