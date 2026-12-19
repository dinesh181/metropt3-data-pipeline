
import os
import json
import time
import tempfile
from pathlib import Path

from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Connect to MinIO
client = Minio(
    endpoint=os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

RAW_BUCKET = "metropt3-raw"
CLEAN_BUCKET = "metropt3-cleaned"

SOURCE = "2020/04/metropt3_2020-04.csv"
DESTINATION = "year=2020/month=04/"

# Sensor fields to preserve
SENSORS = [
    "TP2", "TP3", "H1", "DV_pressure",
    "Reservoirs", "Oil_temperature",
    "Motor_current", "COMP", "DV_eletric",
    "Towers", "MPG", "LPS",
    "Pressure_switch", "Oil_level",
    "Caudal_impulses"
]

start = time.perf_counter()

# 2. Start Spark
spark = (
    SparkSession.builder
    .appName("MetroPT3_Monthly_Cleaning")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    with tempfile.TemporaryDirectory() as temp_dir:
        temp = Path(temp_dir)
        input_file = temp / "april.csv"
        output_dir = temp / "cleaned"

        print("Downloading April data from MinIO...", flush=True)

        client.fget_object(
            RAW_BUCKET,
            SOURCE,
            str(input_file)
        )

        # 3. Read the raw CSV
        raw = (
            spark.read
            .option("header", True)
            .csv(str(input_file))
        )

        required = ["timestamp"] + SENSORS
        missing = [c for c in required if c not in raw.columns]

        if missing:
            raise ValueError(f"Missing columns: {missing}")

        input_count = raw.count()

        # 4. Convert timestamps and sensor values
        # Invalid conversions become NULL rather than crashing.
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

        # These fields are essential for our features
        essential = [
            "timestamp", "TP2", "TP3",
            "Oil_temperature", "Motor_current"
        ]

        valid = typed.dropna(subset=essential).cache()
        valid_count = valid.count()
        invalid_count = input_count - valid_count

        # Remove identical sensor records
        cleaned = valid.dropDuplicates().cache()
        clean_count = cleaned.count()
        duplicate_count = valid_count - clean_count

        # Verify the records belong to April 2020
        wrong_month = cleaned.filter(
            F.date_format("timestamp", "yyyy-MM") != "2020-04"
        ).count()

        if wrong_month:
            raise ValueError(
                f"{wrong_month} records are outside April 2020"
            )

        if clean_count == 0:
            raise ValueError("No valid sensor records found")

        # 5. Save cleaned records in Parquet format
        cleaned.write.mode("overwrite").parquet(
            str(output_dir),
            compression="snappy"
        )

        if not client.bucket_exists(CLEAN_BUCKET):
            client.make_bucket(CLEAN_BUCKET)

        uploaded_files = 0

        for file in output_dir.glob("part-*.parquet"):
            client.fput_object(
                CLEAN_BUCKET,
                DESTINATION + file.name,
                str(file)
            )
            uploaded_files += 1

        if uploaded_files == 0:
            raise RuntimeError("No Parquet files generated")

        # Save a data-quality report
        report = {
            "batch": "2020-04",
            "input_records": input_count,
            "invalid_records": invalid_count,
            "duplicate_records": duplicate_count,
            "cleaned_records": clean_count,
            "parquet_files": uploaded_files
        }

        report_file = temp / "quality_report.json"
        report_file.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8"
        )

        client.fput_object(
            CLEAN_BUCKET,
            "quality/year=2020/month=04/report.json",
            str(report_file),
            content_type="application/json"
        )

        print("\n===== SPARK CLEANING REPORT =====", flush=True)
        for key, value in report.items():
            print(f"{key}: {value}", flush=True)

        print(
            f"Processing time: "
            f"{time.perf_counter() - start:.2f} seconds",
            flush=True
        )
        print("STATUS: SUCCESS", flush=True)

        cleaned.unpersist()
        valid.unpersist()

except Exception as error:
    print(f"STATUS: FAILED - {error}", flush=True)
    raise

finally:
    spark.stop()
