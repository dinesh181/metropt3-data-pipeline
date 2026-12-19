
import hashlib
import logging
import os
import sys
import time
from pathlib import Path

from minio import Minio
from minio.error import S3Error

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

BATCH_DIR = Path("/app/batches")
BUCKET = "metropt3-raw"


def calculate_hash(path):
    """Calculate SHA256 to identify identical file contents."""
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def upload_batch(client, path):
    """Upload one monthly batch safely."""

    year, month = path.stem.replace("metropt3_", "").split("-")
    object_name = f"{year}/{month}/{path.name}"

    file_hash = calculate_hash(path)
    file_size = path.stat().st_size

    # Check whether the same file already exists.
    try:
        existing = client.stat_object(BUCKET, object_name)

        metadata = {
            key.lower().removeprefix("x-amz-meta-"): value
            for key, value in existing.metadata.items()
        }

        if (
            existing.size == file_size
            and metadata.get("sha256") == file_hash
        ):
            logging.info("SKIPPED (already uploaded): %s", path.name)
            return "skipped"

    except S3Error as error:
        if error.code not in ("NoSuchKey", "NoSuchObject"):
            raise

    # Retry if uploading fails.
    for attempt in range(1, 4):
        try:
            client.fput_object(
                bucket_name=BUCKET,
                object_name=object_name,
                file_path=str(path),
                content_type="text/csv",
                metadata={"sha256": file_hash}
            )

            logging.info("UPLOADED: %s", object_name)
            return "uploaded"

        except Exception as error:
            logging.warning(
                "Upload attempt %d failed for %s: %s",
                attempt, path.name, error
            )

            if attempt == 3:
                raise

            time.sleep(2 ** attempt)


def main():
    client = Minio(
        endpoint=os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ACCESS_KEY"],
        secret_key=os.environ["MINIO_SECRET_KEY"],
        secure=False
    )

    if not client.bucket_exists(BUCKET):
        raise RuntimeError(f"Bucket {BUCKET} does not exist")

    files = sorted(BATCH_DIR.glob("metropt3_????-??.csv"))

    if not files:
        raise RuntimeError("No monthly CSV files found")

    uploaded = skipped = failed = 0

    start = time.perf_counter()

    for path in files:
        try:
            result = upload_batch(client, path)

            if result == "uploaded":
                uploaded += 1
            else:
                skipped += 1

        except Exception:
            logging.exception("FAILED: %s", path.name)
            failed += 1

    elapsed = time.perf_counter() - start

    logging.info(
        "SUMMARY | Uploaded=%d | Skipped=%d | Failed=%d | Time=%.2fs",
        uploaded, skipped, failed, elapsed
    )

    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        logging.exception("Ingestion failed")
        sys.exit(1)
