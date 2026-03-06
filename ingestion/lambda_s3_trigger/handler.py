import json
import os
import urllib.parse
import boto3

s3_client = boto3.client("s3")
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "uber-data-lake-bronze")
REQUIRED_FIELDS = ["ride_id", "timestamp", "rider_id", "driver_id"]


def validate_record(record):
    for field in REQUIRED_FIELDS:
        if field not in record or record[field] is None:
            return False, f"Missing or null field: {field}"
    return True, None


def handler(event, context):
    processed = 0
    failed = 0

    for record in event.get("Records", []):
        source_bucket = record["s3"]["bucket"]["name"]
        source_key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])

        print(f"Processing: s3://{source_bucket}/{source_key}")

        if not source_key.endswith((".json", ".csv", ".jsonl")):
            print(f"Skipping unsupported file format: {source_key}")
            continue

        try:
            response = s3_client.get_object(Bucket=source_bucket, Key=source_key)
            content = response["Body"].read().decode("utf-8")

            valid_records = []
            invalid_records = []

            for line in content.strip().split("\n"):
                if not line.strip():
                    continue
                try:
                    record_data = json.loads(line)
                    is_valid, error = validate_record(record_data)
                    if is_valid:
                        valid_records.append(record_data)
                    else:
                        record_data["_validation_error"] = error
                        invalid_records.append(record_data)
                except json.JSONDecodeError as e:
                    invalid_records.append({"_raw": line, "_validation_error": str(e)})

            if valid_records:
                filename = os.path.basename(source_key).replace(".csv", ".json")
                from datetime import datetime
                date_prefix = datetime.utcnow().strftime("year=%Y/month=%m/day=%d")
                bronze_key = f"rides/{date_prefix}/{filename}"

                valid_content = "\n".join(json.dumps(r) for r in valid_records)
                s3_client.put_object(
                    Bucket=BRONZE_BUCKET,
                    Key=bronze_key,
                    Body=valid_content.encode("utf-8"),
                    ContentType="application/json",
                )
                processed += len(valid_records)
                print(f"Wrote {len(valid_records)} valid records to s3://{BRONZE_BUCKET}/{bronze_key}")

            if invalid_records:
                error_key = f"errors/{os.path.basename(source_key)}"
                error_content = "\n".join(json.dumps(r) for r in invalid_records)
                s3_client.put_object(
                    Bucket=BRONZE_BUCKET,
                    Key=error_key,
                    Body=error_content.encode("utf-8"),
                    ContentType="application/json",
                )
                failed += len(invalid_records)
                print(f"Wrote {len(invalid_records)} invalid records to error path")

        except Exception as e:
            print(f"Error processing {source_key}: {str(e)}")
            failed += 1

    return {
        "statusCode": 200,
        "body": json.dumps({
            "processed": processed,
            "failed": failed,
        }),
    }
