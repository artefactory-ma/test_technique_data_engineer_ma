import json
import logging
from datetime import date
from pathlib import Path
from uuid import uuid4

from google.cloud import storage

logger = logging.getLogger(__name__)


def download_silver_trips(
    bucket: storage.Bucket,
    trip_date: date,
    destination: Path,
) -> tuple[list[str], int]:
    """Download the trip files from the published Silver manifest."""
    partition = f"trip_date/{trip_date:%Y/%m/%d}"
    manifest_name = f"transformations/chicago_taxi/{partition}/manifest.json"

    logger.info("Reading gs://%s/%s", bucket.name, manifest_name)
    manifest = json.loads(bucket.blob(manifest_name).download_as_text())
    object_names = manifest["files"]["trips"]

    if manifest["trip_date"] != trip_date.isoformat() or not object_names:
        raise ValueError(f"Invalid Silver manifest for {trip_date}")

    destination.mkdir(parents=True, exist_ok=True)
    local_files: list[str] = []

    for file_number, object_name in enumerate(object_names, start=1):
        local_path = destination / f"part-{file_number:05d}.parquet"
        logger.info("Downloading gs://%s/%s", bucket.name, object_name)
        bucket.blob(object_name).download_to_filename(str(local_path))
        local_files.append(str(local_path))

    return local_files, manifest["counts"]["accepted_rows"]


def publish_gold_day(
    bucket: storage.Bucket,
    trip_date: date,
    output_dir: Path,
    counts: dict[str, int],
) -> str:
    """Upload both Gold datasets and publish the daily manifest."""
    partition = f"trip_date/{trip_date:%Y/%m/%d}"
    version = uuid4().hex
    files: dict[str, list[str]] = {}

    for dataset in ("daily_kpis", "top_pickup_areas"):
        paths = sorted((output_dir / dataset).glob("*.parquet"))
        if not paths:
            raise RuntimeError(f"No Parquet files found for {dataset}")

        files[dataset] = []
        for path in paths:
            object_name = (
                f"gold/chicago_taxi/{dataset}/{partition}/version={version}/{path.name}"
            )
            bucket.blob(object_name).upload_from_filename(str(path))
            files[dataset].append(object_name)

    manifest_name = f"transformations/chicago_taxi/gold/{partition}/manifest.json"

    # Publish the new version only after both datasets are available.
    bucket.blob(manifest_name).upload_from_string(
        json.dumps(
            {
                "trip_date": trip_date.isoformat(),
                "files": files,
                "counts": counts,
            },
            indent=2,
        ),
        content_type="application/json",
    )

    return manifest_name