
import os
import logging

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, HTTPException, Query

# Configure logging
logging.basicConfig(level=logging.INFO)

# Create the FastAPI application
app = FastAPI(
    title="MetroPT-3 Predictive Maintenance Data API",
    description="API for accessing processed industrial sensor features",
    version="1.0.0"
)


# Connect to PostgreSQL
def get_connection():
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
        row_factory=dict_row
    )


# Execute a SELECT query and return the results
def run_query(sql, parameters=()):
    try:
        with get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                return cursor.fetchall()

    except psycopg.Error:
        logging.exception("Database query failed")
        raise HTTPException(
            status_code=503,
            detail="Database temporarily unavailable"
        )


# Endpoint 1: API and database health check
@app.get("/health")
def health():
    run_query("SELECT 1")

    return {
        "status": "healthy",
        "database": "connected"
    }


# Endpoint 2: List available quarters
@app.get("/quarters")
def get_quarters():
    sql = """
        SELECT
            quarter,
            COUNT(*) AS feature_rows,
            SUM(reading_count) AS source_readings
        FROM apu_features
        GROUP BY quarter
        ORDER BY quarter
    """

    return {
        "quarters": run_query(sql)
    }


# Endpoint 3: Retrieve processed sensor features
@app.get("/features")
def get_features(
    quarter: str = Query(
        default="2020-Q2",
        pattern=r"^\d{4}-Q[1-4]$"
    ),
    limit: int = Query(default=5, ge=1, le=100),
    offset: int = Query(default=0, ge=0)
):

    sql = """
        SELECT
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
        FROM apu_features
        WHERE quarter = %s
        ORDER BY window_start
        LIMIT %s OFFSET %s
    """

    rows = run_query(
        sql,
        (quarter, limit, offset)
    )

    return {
        "quarter": quarter,
        "returned_records": len(rows),
        "limit": limit,
        "offset": offset,
        "features": rows
    }
