
from pyspark.sql import SparkSession
import time

# Start Apache Spark
spark = (
    SparkSession.builder
    .appName("MetroPT3_Data_Processing")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

start = time.perf_counter()

# Read one monthly batch
file_path = "/workspace/batches/metropt3_2020-04.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(file_path)
)

# Check the required columns
required_columns = [
    "timestamp",
    "TP2",
    "TP3",
    "Oil_temperature",
    "Motor_current"
]

missing = [
    name for name in required_columns
    if name not in df.columns
]

if missing:
    raise ValueError(f"Missing columns: {missing}")

# Display dataset information
print("\n===== METROPT-3 SPARK TEST =====", flush=True)

df.printSchema()

print("\nSample sensor readings:", flush=True)
df.select(*required_columns).show(5, truncate=False)

row_count = df.count()

print(f"\nTotal April records: {row_count:,}", flush=True)
print(
    f"Processing time: {time.perf_counter() - start:.2f} seconds",
    flush=True
)

spark.stop()
