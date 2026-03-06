import os
import argparse
from datetime import datetime
from ride_event_generator import generate_batch_events

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    HAS_PYARROW = True
except ImportError:
    HAS_PYARROW = False


PARQUET_SCHEMA = pa.schema([
    ("ride_id", pa.string()),
    ("timestamp", pa.string()),
    ("rider_id", pa.string()),
    ("driver_id", pa.string()),
    ("pickup_latitude", pa.float64()),
    ("pickup_longitude", pa.float64()),
    ("dropoff_latitude", pa.float64()),
    ("dropoff_longitude", pa.float64()),
    ("ride_status", pa.string()),
    ("fare_amount", pa.float64()),
    ("surge_multiplier", pa.float64()),
    ("distance_miles", pa.float64()),
    ("duration_minutes", pa.float64()),
    ("payment_type", pa.string()),
    ("vehicle_type", pa.string()),
    ("city", pa.string()),
    ("driver_rating", pa.float64()),
    ("rider_rating", pa.float64()),
    ("tip_amount", pa.float64()),
    ("weather_condition", pa.string()),
    ("traffic_condition", pa.string()),
]) if HAS_PYARROW else None


def events_to_parquet(events, output_dir, partition_by="date"):
    if not HAS_PYARROW:
        raise ImportError("pyarrow is required for Parquet output. Install with: pip install pyarrow")

    os.makedirs(output_dir, exist_ok=True)

    partitions = {}
    for event in events:
        ts = datetime.strptime(event["timestamp"], "%Y-%m-%dT%H:%M:%S.%fZ")
        if partition_by == "date":
            key = ts.strftime("%Y-%m-%d")
        elif partition_by == "month":
            key = ts.strftime("%Y-%m")
        elif partition_by == "city":
            key = event["city"].replace(" ", "_").lower()
        else:
            key = "all"

        partitions.setdefault(key, []).append(event)

    total_files = 0
    for partition_key, partition_events in partitions.items():
        partition_dir = os.path.join(output_dir, f"{partition_by}={partition_key}")
        os.makedirs(partition_dir, exist_ok=True)

        columns = {field: [] for field in PARQUET_SCHEMA.names}
        for event in partition_events:
            for field in PARQUET_SCHEMA.names:
                columns[field].append(event.get(field))

        table = pa.table(columns, schema=PARQUET_SCHEMA)
        output_path = os.path.join(partition_dir, "rides.parquet")
        pq.write_table(table, output_path, compression="snappy")
        total_files += 1

    print(f"Generated {total_files} Parquet files in {output_dir}")
    print(f"Total records: {len(events)}")
    return total_files


def generate_multi_year_dataset(years, events_per_year, output_dir):
    os.makedirs(output_dir, exist_ok=True)
    total = 0

    for year in years:
        print(f"Generating {events_per_year:,} events for {year}...")
        events = generate_batch_events(
            count=events_per_year,
            start_date=f"{year}-01-01",
            end_date=f"{year}-12-31"
        )
        year_dir = os.path.join(output_dir, f"year={year}")
        events_to_parquet(events, year_dir, partition_by="month")
        total += len(events)

    print(f"\nDataset generation complete. Total records: {total:,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Historical Uber Ride Data in Parquet Format")
    parser.add_argument("--events-per-year", type=int, default=100000, help="Events per year")
    parser.add_argument("--years", nargs="+", type=int, default=[2022, 2023, 2024],
                        help="Years to generate data for")
    parser.add_argument("--output-dir", default="sample_data/historical", help="Output directory")
    parser.add_argument("--partition-by", choices=["date", "month", "city"], default="month",
                        help="Partition strategy")

    args = parser.parse_args()
    generate_multi_year_dataset(args.years, args.events_per_year, args.output_dir)
