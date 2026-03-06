import json
import time
import uuid
import random
import argparse
from datetime import datetime

from confluent_kafka import Producer


CITIES = ["New York", "San Francisco", "Los Angeles", "Chicago", "Austin", "Seattle", "Miami", "Boston"]
VEHICLE_TYPES = ["UberX", "UberXL", "UberBlack", "UberPool", "UberComfort", "UberGreen"]
PAYMENT_TYPES = ["CREDIT_CARD", "DEBIT_CARD", "CASH", "WALLET", "UPI"]


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()}: {err}")


def generate_event():
    city = random.choice(CITIES)
    return {
        "ride_id": f"RIDE-{uuid.uuid4().hex[:12].upper()}",
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "rider_id": f"RIDER-{uuid.uuid4().hex[:8].upper()}",
        "driver_id": f"DRIVER-{uuid.uuid4().hex[:8].upper()}",
        "city": city,
        "vehicle_type": random.choice(VEHICLE_TYPES),
        "fare_amount": round(random.uniform(5, 100), 2),
        "surge_multiplier": round(random.uniform(1.0, 3.5), 2),
        "distance_miles": round(random.uniform(0.5, 30), 2),
        "duration_minutes": round(random.uniform(3, 90), 2),
        "payment_type": random.choice(PAYMENT_TYPES),
        "ride_status": random.choices(
            ["COMPLETED", "CANCELLED", "IN_PROGRESS"],
            weights=[75, 10, 15], k=1
        )[0],
    }


def create_producer(bootstrap_servers):
    config = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "uber-ride-producer",
        "acks": "all",
        "retries": 3,
        "batch.size": 16384,
        "linger.ms": 10,
        "compression.type": "snappy",
    }
    return Producer(config)


def produce_events(producer, topic, events_per_second, duration_seconds):
    total = 0
    start = time.time()

    print(f"Producing to topic '{topic}' at {events_per_second} events/sec for {duration_seconds}s...")

    while time.time() - start < duration_seconds:
        for _ in range(events_per_second):
            event = generate_event()
            producer.produce(
                topic=topic,
                key=event["city"].encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report,
            )
            total += 1

        producer.poll(0)
        time.sleep(1)

    producer.flush()
    print(f"Production complete. Total events: {total}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka/MSK Ride Event Producer")
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="uber-ride-events", help="Kafka topic")
    parser.add_argument("--eps", type=int, default=10, help="Events per second")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds")

    args = parser.parse_args()

    producer = create_producer(args.bootstrap_servers)
    produce_events(producer, args.topic, args.eps, args.duration)
