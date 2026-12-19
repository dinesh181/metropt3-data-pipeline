
import csv
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path

# Project paths
ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data/source/MetroPT3(AirCompressor).csv"
OUTPUT = ROOT / "data/batches"

OUTPUT.mkdir(parents=True, exist_ok=True)

counts = Counter()
writers = {}

# Read the CSV row by row to avoid loading everything into RAM
with SOURCE.open("r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    if not reader.fieldnames or "timestamp" not in reader.fieldnames:
        raise ValueError("Timestamp column is missing")

    with ExitStack() as stack:
        for line_number, row in enumerate(reader, start=2):

            if None in row or any(v is None for v in row.values()):
                raise ValueError(f"Invalid CSV row at line {line_number}")

            # Find the month from the timestamp
            try:
                timestamp = datetime.strptime(
                    row["timestamp"], "%Y-%m-%d %H:%M:%S"
                )
            except ValueError as error:
                raise ValueError(
                    f"Invalid timestamp at line {line_number}"
                ) from error

            month = timestamp.strftime("%Y-%m")

            # Create one CSV file for each month
            if month not in writers:
                path = OUTPUT / f"metropt3_{month}.csv"

                output_file = stack.enter_context(
                    path.open("w", encoding="utf-8", newline="")
                )

                writer = csv.DictWriter(
                    output_file, fieldnames=reader.fieldnames
                )
                writer.writeheader()
                writers[month] = writer

            writers[month].writerow(row)
            counts[month] += 1

# Display the results
print("\nMonthly batches created successfully!")

for month, count in sorted(counts.items()):
    print(f"{month}: {count:,} records")

print(f"\nTotal records: {sum(counts.values()):,}")

