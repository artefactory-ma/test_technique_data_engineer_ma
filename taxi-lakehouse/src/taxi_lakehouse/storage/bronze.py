import json
import logging
from datetime import date
from pathlib import Path

from google.cloud import storage

logger = logging.getLogger(__name__)


def download_bronze_day(
    bucket: storage.Bucket,
    trip_date: date,
    destination: Path,
) -> list[str]:
    """Download the CSV files listed in the published Bronze manifest."""
    partition = f"chicago_taxi/trip_date/{trip_date:%Y/%m/%d}"
    manifest_name = f"ingestion/{partition}/manifest.json"

    logger.info("Reading gs://%s/%s", bucket.name, manifest_name)
    manifest = json.loads(bucket.blob(manifest_name).download_as_text())

    if manifest["trip_date"] != trip_date.isoformat() or not manifest["files"]:
        raise ValueError(f"Invalid Bronze manifest for {trip_date}")

    destination.mkdir(parents=True, exist_ok=True)
    local_files: list[str] = []

    for object_name in manifest["files"]:
        local_path = destination / Path(object_name).name
        logger.info("Downloading gs://%s/%s", bucket.name, object_name)
        bucket.blob(object_name).download_to_filename(str(local_path))
        local_files.append(str(local_path))

    return local_files