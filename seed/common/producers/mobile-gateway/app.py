"""mobile-gateway: forwards payments confirmed by the iOS and Android apps."""
import json
import os
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from confluent_kafka import Producer

TOPIC = os.getenv("PAYMENTS_TOPIC", "payments.raw")

USERS = ["kai", "lena", "marco", "nora", "omar", "priya", "quinn", "rosa", "sam", "tara"]
MERCHANTS = ["m-1001", "m-1003", "m-2002", "m-3001"]


@dataclass
class PaymentEvent:
    payment_id: str
    amount: Decimal  # exact cents, never a float
    currency: str
    email: str
    card_number: str
    merchant_id: str
    event_time: str
    source: str = "mobile-gateway"


def display_amount(amount: Decimal) -> str:
    """The amount as the customer sees it on the receipt, e.g. 15.500,00 €."""
    return f"{amount:,.2f}".translate(str.maketrans(",.", ".,")) + " €"


def next_payment() -> PaymentEvent:
    roll = random.random()
    if roll < 0.08:
        cents = random.randint(1_000_000, 2_500_000)   # 10.000 - 25.000 EUR
    elif roll < 0.25:
        cents = random.randint(100_000, 999_999)       # 1.000 - 9.999,99 EUR
    else:
        cents = random.randint(500, 90_000)            # 5 - 900 EUR
    return PaymentEvent(
        payment_id=str(uuid.uuid4()),
        amount=Decimal(cents) / 100,
        currency="EUR",
        email=f"{random.choice(USERS)}.{random.randint(1, 99)}@example.com",
        card_number="5" + "".join(random.choices("0123456789", k=15)),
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
        "client.id": "mobile-gateway",
    })
    while True:
        event = next_payment()
        payload = json.dumps({**asdict(event), "amount": display_amount(event.amount)})
        producer.produce(TOPIC, key=event.payment_id, value=payload)
        producer.poll(0)
        time.sleep(1)


if __name__ == "__main__":
    main()
