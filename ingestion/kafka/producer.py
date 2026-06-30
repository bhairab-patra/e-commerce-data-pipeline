"""
Kafka Avro Producer — Ecommerce Order Events
=============================================
Simulates the application layer publishing order events.
In production this code lives in the ecommerce backend service (Java/Node/Python).
This file is here for local testing and load simulation.

Usage:
    python ingestion/kafka/producer.py --count 1000000
"""
import argparse
import uuid
import random
from decimal import Decimal
from datetime import datetime, timezone
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from config.settings import KAFKA
from utils.logger import get_logger

log = get_logger("kafka.producer")

PRODUCTS    = [f"PROD-{i:06d}" for i in range(1, 10001)]     # 10k products
CUSTOMERS   = [f"CUST-{i:08d}" for i in range(1, 1000001)]   # 1M customers
STATUSES    = ["pending", "confirmed", "shipped", "delivered", "cancelled"]
CURRENCIES  = ["USD", "INR", "EUR", "GBP", "SGD"]


def make_order_event() -> dict:
    items = [
        {
            "product_id": random.choice(PRODUCTS),
            "qty": random.randint(1, 5),
            "unit_price": float(round(random.uniform(10.0, 500.0), 2)),
        }
        for _ in range(random.randint(1, 4))
    ]
    total = sum(i["qty"] * i["unit_price"] for i in items)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return {
        "order_id":     f"ORD-{uuid.uuid4().hex[:12].upper()}",
        "customer_id":  random.choice(CUSTOMERS),
        "order_status": random.choice(STATUSES),
        "total_amount": float(round(total, 2)),
        "currency":     random.choice(CURRENCIES),
        "items":        items,
        "placed_at":    now_ms,
        "updated_at":   now_ms,
        "metadata":     {"source": "web", "platform": random.choice(["ios", "android", "web"])},
    }


def delivery_report(err, msg):
    if err:
        log.error(f"Delivery failed: {err}")


def produce(count: int):
    schema_registry = SchemaRegistryClient({"url": KAFKA.schema_registry_url})

    with open("ingestion/kafka/schemas/order_schema.avsc") as f:
        avro_schema_str = f.read()

    avro_serializer = AvroSerializer(schema_registry, avro_schema_str)

    producer = SerializingProducer({
        "bootstrap.servers": KAFKA.bootstrap_servers,
        "value.serializer": avro_serializer,
    })

    log.info(f"Producing {count:,} order events to {KAFKA.topic_orders}")
    for i in range(count):
        event = make_order_event()
        producer.produce(
            topic=KAFKA.topic_orders,
            key=event["order_id"],
            value=event,
            on_delivery=delivery_report,
        )
        if i % 10_000 == 0:
            producer.poll(0)
            log.info(f"  ... {i:,} events sent")

    producer.flush()
    log.info("All events produced.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100_000)
    args = parser.parse_args()
    produce(args.count)
