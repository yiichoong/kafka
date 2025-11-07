from datetime import datetime
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)


def delivery_callback(err, msg):
    if err:
        print(f"[ERROR] Message failed delivery: {err}")
    else:
        topic = msg.topic()
        key = msg.key().decode("utf-8") if msg.key() else "(no key)"
        print(
            f"Produced to {topic} | partition=[{msg.partition()}] | "
            f"key={key:>12} | offset={msg.offset()}"
        )


if __name__ == "__main__":
    # Load schema
    with open("purchase_order.avsc") as f:
        schema = f.read()

    sr = SchemaRegistryClient({"url": "http://localhost:8081"})
    avro_serializer = AvroSerializer(sr, schema)

    producer = Producer({"bootstrap.servers": "localhost:9092"})

    # Helper
    ts = lambda: int(datetime.now().timestamp() * 1000)

    samples = [
        {
            "order_id": "ORD-2025-001",
            "customer_id": "CUST-789",
            "item": "Wireless Mouse",
            "price": 45.99,
            "quantity": 2,
            "currency": "MYR",
            "timestamp": ts(),
            "tags": ["electronics", "peripheral"],
            "is_gift": True,
        },
        {
            "order_id": "ORD-2025-002",
            "customer_id": "CUST-123",
            "item": "USB-C Hub",
            "price": 89.50,
            "quantity": 1,
            "currency": "MYR",
            "timestamp": ts(),
            "tags": ["accessories", "usb"],
            "is_gift": False,
        },
        {
            "order_id": "ORD-2025-003",
            "customer_id": "CUST-456",
            "item": "Mechanical Keyboard",
            "price": 299.00,
            "quantity": 1,
            "currency": "MYR",
            "timestamp": ts(),
            "tags": ["gaming", "keyboard", "rgb"],
            "is_gift": False,
        },
    ]

    for rec in samples:
        string_serializer = StringSerializer("utf_8")

        producer.produce(
            topic="demo",
            key=string_serializer(str(uuid4())),
            value=avro_serializer(
                rec, SerializationContext("demo", MessageField.VALUE)
            ),
            callback=delivery_callback,
        )

    producer.flush()
