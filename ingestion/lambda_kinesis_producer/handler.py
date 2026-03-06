import json
import os
import boto3
import uuid
from datetime import datetime

kinesis_client = boto3.client("kinesis")
STREAM_NAME = os.environ.get("KINESIS_STREAM_NAME", "uber-ride-events")


def validate_event(event):
    required_fields = [
        "rider_id", "driver_id",
        "pickup_latitude", "pickup_longitude",
        "dropoff_latitude", "dropoff_longitude",
    ]
    for field in required_fields:
        if field not in event:
            raise ValueError(f"Missing required field: {field}")

    for lat_field in ["pickup_latitude", "dropoff_latitude"]:
        if not -90 <= event[lat_field] <= 90:
            raise ValueError(f"Invalid latitude: {event[lat_field]}")

    for lon_field in ["pickup_longitude", "dropoff_longitude"]:
        if not -180 <= event[lon_field] <= 180:
            raise ValueError(f"Invalid longitude: {event[lon_field]}")


def enrich_event(event):
    event["ride_id"] = f"RIDE-{uuid.uuid4().hex[:12].upper()}"
    event["timestamp"] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    event["ingestion_timestamp"] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    event.setdefault("ride_status", "REQUESTED")
    return event


def handler(event, context):
    try:
        if event.get("httpMethod") == "POST":
            body = json.loads(event.get("body", "{}"))
        else:
            body = event

        if isinstance(body, list):
            ride_events = body
        else:
            ride_events = [body]

        success_count = 0
        error_count = 0
        errors = []

        records = []
        for ride_event in ride_events:
            try:
                validate_event(ride_event)
                enriched = enrich_event(ride_event)
                records.append({
                    "Data": json.dumps(enriched).encode("utf-8"),
                    "PartitionKey": enriched.get("city", "unknown"),
                })
                success_count += 1
            except (ValueError, KeyError) as e:
                error_count += 1
                errors.append({"event": ride_event.get("ride_id", "unknown"), "error": str(e)})

        if records:
            batch_size = 500
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                response = kinesis_client.put_records(
                    StreamName=STREAM_NAME,
                    Records=batch,
                )
                failed = response.get("FailedRecordCount", 0)
                if failed > 0:
                    error_count += failed
                    success_count -= failed

        return {
            "statusCode": 200,
            "headers": {
                "Content-Type": "application/json",
                "Access-Control-Allow-Origin": "*",
            },
            "body": json.dumps({
                "message": "Events processed",
                "success_count": success_count,
                "error_count": error_count,
                "errors": errors[:10],
            }),
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"error": str(e)}),
        }
