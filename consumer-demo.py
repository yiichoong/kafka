import json

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

if __name__ == "__main__":
    with open("purchase_order.avsc") as f:
        schema_str = f.read()

    sr = SchemaRegistryClient({"url": "http://localhost:8081"})

    avro_deserializer = AvroDeserializer(sr, schema_str)

    consumer = Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": "demo-consumer",
            "auto.offset.reset": "earliest",
        }
    )

    consumer.subscribe(["demo"])

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                print("Waiting...")
                continue
            elif msg.error():
                print(f"[ERROR]: {msg.error()}")
                continue

            data = avro_deserializer(
                msg.value(), SerializationContext(msg.topic(), MessageField.VALUE)
            )

            if data is not None:
                print(json.dumps(data, indent=2))

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
