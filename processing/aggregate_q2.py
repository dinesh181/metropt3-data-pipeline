
import os
import json
import time
import tempfile
from pathlib import Path

from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

start = time.perf_counter()

# Connect to MinIO
client = Minio(
    endpoint=os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

SOURCE_BUCKET = "metropt3-cleaned"
TARGET_BUCKET = "metropt3-curated"

YEAR = "2020"
QUARTER = "Q2"
MONTHS = ["04", "05", "06"]

# Start Spark
spark = (
    SparkSession.builder
    .appName("MetroPT3_Quarterly_Features")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    with tempfile.TemporaryDirectory() as temp_dir:
        temp = Path(temp_dir)
        parquet_paths = []

        # Download cleaned Parquet data for all 3 months
        for month in MONTHS:
            prefix = f"year={YEAR}/month={month}/"

            objects = [
                obj for obj in client.list_objects(
                    SOURCE_BUCKET,
                    prefix=prefix,
                    recursive=True
                )
                if obj.object_name.endswith(".parquet")
            ]

            if not objects:
                raise RuntimeError(
                    f"No cleaned data found for {YEAR}-{month}"
                )

            for index, obj in enumerate(objects):
                local_file = temp / f"{month}_{index}.parquet"

                client.fget_object(
                    SOURCE_BUCKET,
                    obj.object_name,
                    str(local_file)
                )

                parquet_paths.append(str(local_file))

            print(f"Loaded cleaned data: {YEAR}-{month}", flush=True)

        # Read all Q2 data using Spark
        df = spark.read.parquet(*parquet_paths)

        input_count = df.count()

        if input_count == 0:
            raise RuntimeError("Quarterly input is empty")

        # Validate that all records belong to Q2
        wrong_period = df.filter(
            (F.col("timestamp") < "2020-04-01") |
            (F.col("timestamp") >= "2020-07-01")
        ).count()

        if wrong_period:
            raise ValueError(
                f"{wrong_period} records outside Q2"
            )

        # Create features for each hour
        features = (
            df.groupBy(
                F.date_trunc(
                    "hour", F.col("timestamp")
                ).alias("window_start")
            )
            .agg(
                F.count("*").alias("reading_count"),

                F.round(F.avg("TP2"), 3).alias("avg_tp2"),
                F.round(F.avg("TP3"), 3).alias("avg_tp3"),

                F.round(
                    F.avg("Oil_temperature"), 3
                ).alias("avg_oil_temperature"),

                F.round(
                    F.max("Oil_temperature"), 3
                ).alias("max_oil_temperature"),

                F.round(
                    F.avg("Motor_current"), 3
                ).alias("avg_motor_current"),

                F.round(
                    F.max("Motor_current"), 3
                ).alias("max_motor_current"),

                F.round(
                    F.avg("COMP"), 3
                ).alias("avg_comp_signal")
            )
            .withColumn("quarter", F.lit("2020-Q2"))
            .orderBy("window_start")
        )

        feature_count = features.count()

        if feature_count == 0:
            raise RuntimeError("No quarterly features generated")

        # Store curated features as Parquet
        output_dir = temp / "quarterly_features"

        features.coalesce(1).write.mode("overwrite").parquet(
            str(output_dir),
            compression="snappy"
        )

        output_files = list(
            output_dir.glob("part-*.parquet")
        )

        if len(output_files) != 1:
            raise RuntimeError("Expected one Parquet output")

        if not client.bucket_exists(TARGET_BUCKET):
            client.make_bucket(TARGET_BUCKET)

        # Fixed filename allows safe replacement on rerun
        client.fput_object(
            TARGET_BUCKET,
            "year=2020/quarter=Q2/features.parquet",
            str(output_files[0])
        )

        report = {
            "quarter": "2020-Q2",
            "source_records": input_count,
            "feature_rows": feature_count,
            "processing_seconds": round(
                time.perf_counter() - start, 2
            ),
            "status": "SUCCESS"
        }

        report_path = temp / "quarterly_report.json"
        report_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8"
        )

        client.fput_object(
            TARGET_BUCKET,
            "year=2020/quarter=Q2/report.json",
            str(report_path),
            content_type="application/json"
        )

        print("\n===== QUARTERLY FEATURE SUMMARY =====")
        for key, value in report.items():
            print(f"{key}: {value}", flush=True)

        print("\nSample ML-ready features:")
        features.show(5, truncate=False)

finally:
    spark.stop()
