
import os
import json
import time
import tempfile
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
from minio import Minio

start = time.perf_counter()

BUCKET = "metropt3-curated"
PREFIX = "year=2020/quarter=Q2/"
QUARTER = "2020-Q2"

COLUMNS = [
    "window_start",
    "reading_count",
    "avg_tp2",
    "avg_tp3",
    "avg_oil_temperature",
    "max_oil_temperature",
    "avg_motor_current",
    "max_motor_current",
    "avg_comp_signal",
    "quarter"
]

# Connect to MinIO
minio = Minio(
    endpoint=os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

with tempfile.TemporaryDirectory() as temp_dir:
    data_path = Path(temp_dir) / "features.parquet"
    report_path = Path(temp_dir) / "report.json"

    # Download the quarterly data and quality report
    minio.fget_object(
        BUCKET,
        PREFIX + "features.parquet",
        str(data_path)
    )

    minio.fget_object(
        BUCKET,
        PREFIX + "report.json",
        str(report_path)
    )

    # Read the Parquet file
    table = pq.read_table(data_path)
    rows = table.to_pylist()

    report = json.loads(report_path.read_text())

    # Validate the data before inserting it
    missing = set(COLUMNS) - set(table.column_names)

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    if not rows:
        raise ValueError("No feature records found")

    if len(rows) != report["feature_rows"]:
        raise ValueError("Feature row count mismatch")

    if any(row["quarter"] != QUARTER for row in rows):
        raise ValueError("Unexpected quarter found")

    total_readings = sum(
        row["reading_count"] for row in rows
    )

    if total_readings != report["source_records"]:
        raise ValueError("Source record count mismatch")

    print(f"Downloaded {len(rows)} feature rows")

    # Prepare the data for SQL insertion
    values = [
        tuple(row[column] for column in COLUMNS)
        for row in rows
    ]

    # Connect to PostgreSQL
    with psycopg.connect(
        host="postgres",
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"]
    ) as connection:

        with connection.cursor() as cursor:

            # Replace Q2 data in one database transaction.
            # If insertion fails, changes are rolled back.
            cursor.execute(
                "DELETE FROM apu_features WHERE quarter = %s",
                (QUARTER,)
            )

            cursor.executemany(
                """
                INSERT INTO apu_features (
                    window_start,
                    reading_count,
                    avg_tp2,
                    avg_tp3,
                    avg_oil_temperature,
                    max_oil_temperature,
                    avg_motor_current,
                    max_motor_current,
                    avg_comp_signal,
                    quarter
                )
                VALUES (%s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s)
                """,
                values
            )

            # Verify the database results
            cursor.execute(
                """
                SELECT COUNT(*), SUM(reading_count)
                FROM apu_features
                WHERE quarter = %s
                """,
                (QUARTER,)
            )

            db_rows, db_readings = cursor.fetchone()

            if db_rows != len(rows):
                raise ValueError("Database row count mismatch")

            if db_readings != total_readings:
                raise ValueError("Database reading count mismatch")

    print("\n===== POSTGRESQL LOADING SUMMARY =====")
    print(f"Quarter: {QUARTER}")
    print(f"Feature rows loaded: {db_rows}")
    print(f"Sensor readings represented: {db_readings}")
    print(
        f"Loading time: {time.perf_counter() - start:.2f} seconds"
    )
    print("STATUS: SUCCESS")
