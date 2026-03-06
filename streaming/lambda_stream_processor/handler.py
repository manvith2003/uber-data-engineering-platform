import json
import os
import base64
import boto3
from datetime import datetime
from decimal import Decimal

dynamodb = boto3.resource("dynamodb")
firehose = boto3.client("firehose")
TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "uber-de-dev-ride-metrics")
FIREHOSE_STREAM = os.environ.get("FIREHOSE_STREAM", "uber-de-dev-firehose")


def enrich_event(event):
    from math import radians, cos, sin, asin, sqrt

    def haversine(lat1, lon1, lat2, lon2):
        lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = sin(dlat / 2) ** 2 + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
        return 2 * 3956 * asin(sqrt(a))

    event["calculated_distance"] = round(
        haversine(
            event["pickup_latitude"], event["pickup_longitude"],
            event["dropoff_latitude"], event["dropoff_longitude"]
        ), 2
    )

    ts = datetime.strptime(event["timestamp"], "%Y-%m-%dT%H:%M:%S.%fZ")
    event["hour_of_day"] = ts.hour
    event["day_of_week"] = ts.strftime("%A")
    event["is_weekend"] = ts.weekday() >= 5
    event["is_rush_hour"] = ts.hour in [7, 8, 9, 17, 18, 19]
    event["processing_timestamp"] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    if event.get("fare_amount") and event.get("distance_miles") and event["distance_miles"] > 0:
        event["fare_per_mile"] = round(event["fare_amount"] / event["distance_miles"], 2)
    else:
        event["fare_per_mile"] = 0.0

    return event


def update_live_metrics(table, event):
    city = event.get("city", "Unknown")
    hour = datetime.utcnow().strftime("%Y-%m-%dT%H:00:00Z")

    try:
        table.update_item(
            Key={"city": city, "timestamp": hour},
            UpdateExpression="""
                SET ride_count = if_not_exists(ride_count, :zero) + :one,
                    total_fare = if_not_exists(total_fare, :zero) + :fare,
                    total_distance = if_not_exists(total_distance, :zero) + :dist,
                    avg_surge = if_not_exists(avg_surge, :zero) + :surge,
                    last_updated = :now,
                    #ttl_attr = :ttl
            """,
            ExpressionAttributeNames={
                "#ttl_attr": "ttl"
            },
            ExpressionAttributeValues={
                ":zero": Decimal("0"),
                ":one": Decimal("1"),
                ":fare": Decimal(str(event.get("fare_amount", 0))),
                ":dist": Decimal(str(event.get("distance_miles", 0))),
                ":surge": Decimal(str(event.get("surge_multiplier", 1))),
                ":now": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                ":ttl": int((datetime.utcnow().timestamp()) + 86400 * 7),
            },
        )
    except Exception as e:
        print(f"DynamoDB update error for {city}: {str(e)}")


def handler(event, context):
    table = dynamodb.Table(TABLE_NAME)
    processed = 0
    errors = 0

    firehose_records = []

    for record in event.get("Records", []):
        try:
            payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            ride_event = json.loads(payload)

            enriched = enrich_event(ride_event)

            firehose_records.append({
                "Data": (json.dumps(enriched) + "\n").encode("utf-8")
            })

            if enriched.get("ride_status") == "COMPLETED":
                update_live_metrics(table, enriched)

            processed += 1

        except Exception as e:
            print(f"Error processing record: {str(e)}")
            errors += 1

    if firehose_records:
        batch_size = 500
        for i in range(0, len(firehose_records), batch_size):
            batch = firehose_records[i:i + batch_size]
            try:
                firehose.put_record_batch(
                    DeliveryStreamName=FIREHOSE_STREAM,
                    Records=batch,
                )
            except Exception as e:
                print(f"Firehose batch write error: {str(e)}")
                errors += len(batch)

    print(f"Processed: {processed}, Errors: {errors}")
    return {"statusCode": 200, "processed": processed, "errors": errors}
