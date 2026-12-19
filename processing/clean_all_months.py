
import os
import re
import json
import time
import tempfile
from pathlib import Path

from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Connect to MinIO
client = Minio(
    endpoint=os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

RAW_BUCKET = "metropt3-raw"
CLEAN_BUCKET = "metropt3-cleaned"

SENSORS = [
    "TP2", "TP3", "H1", "DV_pressure",
    "Reservoirs", "Oil_temperature",
    "Motor_current", "COMP", "DV_eletric",
    "Towers", "MPG", "LPS",
    "Pressure_switch", "Oil_level",
    "Caudal_impulses"
]

ESSENTIAL = [
    "timestamp", "TP2", "TP3",
    "Oil_temperature", "Motor_current"
]

# Start Spark once for all batches
spark = (
    SparkSession.builder
    .appName("MetroPT3_All_Months_Cleaning")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def process_month(object_name, year, month):
    start = time.perf_counter()
    batch = f"{year}-{month}"

    with tempfile.TemporaryDirectory() as temp_dir:
        temp = Path(temp_dir)
        input_file = temp / "input.csv"
        output_dir = temp / "cleaned"

        print(f"\nProcessing batch: {batch}", flush=True)

        # Download original monthly CSV from MinIO
        client.fget_object(
            RAW_BUCKET, object_name, str(input_file)
        )

        raw = (
            spark.read
            .option("header", True)
            .csv(str(input_file))
        )

        # Validate source columns
        required = ["timestamp"] + SENSORS
        missing = [c for c in required if c not in raw.columns]

        if missing:
            raise ValueError(f"Missing columns: {missing}")

        input_count = raw.count()

        # Convert timestamps and sensor values
        typed = raw.select(
            F.try_to_timestamp(
                F.col("timestamp"),
                F.lit("yyyy-MM-dd HH:mm:ss")
            ).alias("timestamp"),
            *[
                F.expr(f"try_cast(`{c}` AS DOUBLE)").alias(c)
                for c in SENSORS
            ]
        )

        # Remove records missing essential data
        valid = typed.dropna(subset=ESSENTIAL)
        valid_count = valid.count()

        # Remove fully identical sensor records
        cleaned = valid.dropDuplicates()
        clean_count = cleaned.count()

        invalid_count = input_count - valid_count
        duplicate_count = valid_count - clean_count

        if clean_count == 0:
            raise ValueError("No valid records found")

        # Validate batch month
        wrong_month = cleaned.filter(
            F.date_format("timestamp", "yyyy-MM") != batch
        ).count()

        if wrong_month:
            raise ValueError(
                f"{wrong_month} records have incorrect months"
            )

        # Write cleaned data as compressed Parquet
        cleaned.coalesce(2).write.mode("overwrite").parquet(
            str(output_dir),
            compression="snappy"
        )

        parquet_files = sorted(
            output_dir.glob("part-*.parquet")
        )

        if not parquet_files:
            raise RuntimeError("No Parquet output generated")

        prefix = f"year={year}/month={month}/"
        new_names = set()

        # Upload using predictable filenames
        for index, file in enumerate(parquet_files):
            object_key = f"{prefix}part-{index:05d}.parquet"

            client.fput_object(
                CLEAN_BUCKET,
                object_key,
                str(file)
            )
            new_names.add(object_key)

        # Remove old Parquet files from earlier runs
        for old in client.list_objects(
            CLEAN_BUCKET, prefix=prefix, recursive=True
        ):
            if (
                old.object_name.endswith(".parquet")
                and old.object_name not in new_names
            ):
                client.remove_object(
                    CLEAN_BUCKET, old.object_name
                )

        elapsed = round(time.perf_counter() - start, 2)

        # Prepare data-quality report
        report = {
            "batch": batch,
            "source": object_name,
            "input_records": input_count,
            "invalid_records": invalid_count,
            "duplicate_records": duplicate_count,
            "cleaned_records": clean_count,
            "parquet_files": len(parquet_files),
            "processing_seconds": elapsed,
            "status": "SUCCESS"
        }

        report_file = temp / "report.json"
        report_file.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8"
        )

        client.fput_object(
            CLEAN_BUCKET,
            f"quality/year={year}/month={month}/report.json",
            str(report_file),
            content_type="application/json"
        )

        print(
            f"SUCCESS | {batch} | "
            f"Input: {input_count:,} | "
            f"Cleaned: {clean_count:,} | "
            f"Invalid: {invalid_count} | "
            f"Duplicates: {duplicate_count} | "
            f"Time: {elapsed}s",
            flush=True
        )

        return input_count, clean_count


try:
    if not client.bucket_exists(CLEAN_BUCKET):
        client.make_bucket(CLEAN_BUCKET)

    # Find all uploaded monthly CSV files
    batches = []

    for obj in client.list_objects(
        RAW_BUCKET, recursive=True
    ):
        match = re.fullmatch(
            r"(\d{4})/(\d{2})/metropt3_(\d{4})-(\d{2})\.csv",
            obj.object_name
        )

        if match:
            year, month, file_year, file_month = match.groups()

            if year == file_year and month == file_month:
                batches.append((obj.object_name, year, month))

    if not batches:
        raise RuntimeError("No monthly batches found")

    total_input = 0
    total_cleaned = 0

    for object_name, year, month in sorted(batches):
        input_rows, cleaned_rows = process_month(
            object_name, year, month
        )
        total_input += input_rows
        total_cleaned += cleaned_rows

    print("\n===== FINAL PROCESSING SUMMARY =====")
    print(f"Monthly batches: {len(batches)}")
    print(f"Total input records: {total_input:,}")
    print(f"Total cleaned records: {total_cleaned:,}")
    print("STATUS: SUCCESS")

finally:
    spark.stop()
