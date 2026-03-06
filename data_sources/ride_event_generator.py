import json
import uuid
import random
import argparse
import time
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import boto3

CITIES = {
    "New York": {"lat_range": (40.6, 40.9), "lon_range": (-74.1, -73.7)},
    "San Francisco": {"lat_range": (37.7, 37.85), "lon_range": (-122.5, -122.35)},
    "Los Angeles": {"lat_range": (33.9, 34.1), "lon_range": (-118.4, -118.1)},
    "Chicago": {"lat_range": (41.8, 42.0), "lon_range": (-87.75, -87.6)},
    "Austin": {"lat_range": (30.2, 30.4), "lon_range": (-97.8, -97.6)},
    "Seattle": {"lat_range": (47.5, 47.7), "lon_range": (-122.4, -122.25)},
    "Miami": {"lat_range": (25.7, 25.9), "lon_range": (-80.3, -80.1)},
    "Boston": {"lat_range": (42.3, 42.4), "lon_range": (-71.1, -71.0)},
}

VEHICLE_TYPES = ["UberX", "UberXL", "UberBlack", "UberPool", "UberComfort", "UberGreen"]
PAYMENT_TYPES = ["CREDIT_CARD", "DEBIT_CARD", "CASH", "WALLET", "UPI"]
WEATHER_CONDITIONS = ["CLEAR", "RAIN", "SNOW", "FOG", "STORM"]
TRAFFIC_CONDITIONS = ["LOW", "MODERATE", "HIGH", "SEVERE"]
RIDE_STATUSES = ["REQUESTED", "ACCEPTED", "IN_PROGRESS", "COMPLETED", "CANCELLED"]

BASE_FARES = {
    "UberX": 2.50, "UberXL": 3.85, "UberBlack": 7.00,
    "UberPool": 1.50, "UberComfort": 3.50, "UberGreen": 2.75,
}

PER_MILE_RATES = {
    "UberX": 1.75, "UberXL": 2.85, "UberBlack": 3.75,
    "UberPool": 1.00, "UberComfort": 2.10, "UberGreen": 1.85,
}

PER_MINUTE_RATES = {
    "UberX": 0.35, "UberXL": 0.50, "UberBlack": 0.65,
    "UberPool": 0.20, "UberComfort": 0.40, "UberGreen": 0.35,
}


def generate_ride_id() -> str:
    return f"RIDE-{uuid.uuid4().hex[:12].upper()}"


def generate_user_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def get_surge_multiplier(hour: int, weather: str, traffic: str) -> float:
    base_surge = 1.0
    if hour in [7, 8, 9, 17, 18, 19]:
        base_surge += random.uniform(0.3, 1.0)
    if hour in [22, 23, 0, 1, 2]:
        base_surge += random.uniform(0.2, 0.8)
    if weather in ["RAIN", "STORM", "SNOW"]:
        base_surge += random.uniform(0.3, 0.7)
    if traffic in ["HIGH", "SEVERE"]:
        base_surge += random.uniform(0.2, 0.5)
    return round(min(base_surge, 5.0), 2)


def calculate_fare(vehicle_type: str, distance: float, duration: float, surge: float) -> float:
    base = BASE_FARES[vehicle_type]
    distance_charge = PER_MILE_RATES[vehicle_type] * distance
    time_charge = PER_MINUTE_RATES[vehicle_type] * duration
    subtotal = (base + distance_charge + time_charge) * surge
    booking_fee = random.uniform(1.50, 3.50)
    return round(subtotal + booking_fee, 2)


def generate_single_ride_event(timestamp: Optional[datetime] = None) -> Dict:
    city_name = random.choice(list(CITIES.keys()))
    city = CITIES[city_name]

    if timestamp is None:
        timestamp = datetime.utcnow()

    hour = timestamp.hour
    weather = random.choices(
        WEATHER_CONDITIONS,
        weights=[50, 25, 5, 10, 10],
        k=1
    )[0]
    traffic = random.choices(
        TRAFFIC_CONDITIONS,
        weights=[20, 40, 30, 10] if hour in range(7, 20) else [50, 30, 15, 5],
        k=1
    )[0]

    vehicle_type = random.choices(
        VEHICLE_TYPES,
        weights=[40, 15, 5, 25, 10, 5],
        k=1
    )[0]

    distance = round(random.uniform(0.5, 35.0), 2)
    duration = round(distance * random.uniform(2.0, 5.0) + random.uniform(3, 15), 2)
    surge = get_surge_multiplier(hour, weather, traffic)

    ride_status = random.choices(
        RIDE_STATUSES,
        weights=[5, 5, 10, 75, 5],
        k=1
    )[0]

    fare = calculate_fare(vehicle_type, distance, duration, surge) if ride_status == "COMPLETED" else 0.0
    tip = round(fare * random.uniform(0, 0.25), 2) if ride_status == "COMPLETED" and random.random() > 0.4 else 0.0

    event = {
        "ride_id": generate_ride_id(),
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "rider_id": generate_user_id("RIDER"),
        "driver_id": generate_user_id("DRIVER"),
        "pickup_latitude": round(random.uniform(*city["lat_range"]), 6),
        "pickup_longitude": round(random.uniform(*city["lon_range"]), 6),
        "dropoff_latitude": round(random.uniform(*city["lat_range"]), 6),
        "dropoff_longitude": round(random.uniform(*city["lon_range"]), 6),
        "ride_status": ride_status,
        "fare_amount": fare,
        "surge_multiplier": surge,
        "distance_miles": distance,
        "duration_minutes": duration,
        "payment_type": random.choice(PAYMENT_TYPES),
        "vehicle_type": vehicle_type,
        "city": city_name,
        "driver_rating": round(random.uniform(3.5, 5.0), 1) if ride_status == "COMPLETED" else None,
        "rider_rating": round(random.uniform(3.0, 5.0), 1) if ride_status == "COMPLETED" else None,
        "tip_amount": tip,
        "weather_condition": weather,
        "traffic_condition": traffic,
    }
    return event


def generate_batch_events(count: int, start_date: str, end_date: str) -> List[Dict]:
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    delta = (end - start).total_seconds()

    events = []
    for _ in range(count):
        random_ts = start + timedelta(seconds=random.uniform(0, delta))
        events.append(generate_single_ride_event(random_ts))
    return sorted(events, key=lambda x: x["timestamp"])


def stream_to_kinesis(stream_name: str, region: str, events_per_second: int = 10, duration_seconds: int = 60):
    kinesis = boto3.client("kinesis", region_name=region)
    total_sent = 0
    start_time = time.time()

    print(f"Streaming to Kinesis stream '{stream_name}' at {events_per_second} events/sec...")

    while time.time() - start_time < duration_seconds:
        records = []
        for _ in range(events_per_second):
            event = generate_single_ride_event()
            records.append({
                "Data": json.dumps(event).encode("utf-8"),
                "PartitionKey": event["city"],
            })

        response = kinesis.put_records(StreamName=stream_name, Records=records)
        failed = response.get("FailedRecordCount", 0)
        total_sent += len(records) - failed

        if failed > 0:
            print(f"Warning: {failed} records failed to write")

        time.sleep(1)

    print(f"Streaming complete. Total records sent: {total_sent}")


def save_to_file(events: List[Dict], output_path: str, fmt: str = "json"):
    if fmt == "json":
        with open(output_path, "w") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
    elif fmt == "csv":
        import csv
        if not events:
            return
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=events[0].keys())
            writer.writeheader()
            writer.writerows(events)
    print(f"Saved {len(events)} events to {output_path}")


def upload_to_s3(file_path: str, bucket: str, key: str, region: str = "us-east-1"):
    s3 = boto3.client("s3", region_name=region)
    s3.upload_file(file_path, bucket, key)
    print(f"Uploaded {file_path} to s3://{bucket}/{key}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Uber Ride Event Generator")
    parser.add_argument("--mode", choices=["batch", "stream", "local"], required=True,
                        help="Generation mode: batch (bulk file), stream (Kinesis), local (stdout)")
    parser.add_argument("--count", type=int, default=10000, help="Number of events for batch mode")
    parser.add_argument("--start-date", default="2024-01-01", help="Start date for batch (YYYY-MM-DD)")
    parser.add_argument("--end-date", default="2024-12-31", help="End date for batch (YYYY-MM-DD)")
    parser.add_argument("--output", default="ride_events.json", help="Output file path")
    parser.add_argument("--format", choices=["json", "csv"], default="json", help="Output format")
    parser.add_argument("--stream-name", default="uber-ride-events", help="Kinesis stream name")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    parser.add_argument("--eps", type=int, default=10, help="Events per second for streaming")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds for streaming")
    parser.add_argument("--s3-bucket", help="S3 bucket to upload batch output")
    parser.add_argument("--s3-key", help="S3 key for the uploaded file")

    args = parser.parse_args()

    if args.mode == "local":
        for _ in range(min(args.count, 10)):
            event = generate_single_ride_event()
            print(json.dumps(event, indent=2))

    elif args.mode == "batch":
        print(f"Generating {args.count} ride events from {args.start_date} to {args.end_date}...")
        events = generate_batch_events(args.count, args.start_date, args.end_date)
        save_to_file(events, args.output, args.format)

        if args.s3_bucket and args.s3_key:
            upload_to_s3(args.output, args.s3_bucket, args.s3_key, args.region)

    elif args.mode == "stream":
        stream_to_kinesis(args.stream_name, args.region, args.eps, args.duration)
