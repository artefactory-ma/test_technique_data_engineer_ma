import json
from datetime import date
from pathlib import Path
from uuid import uuid4

from google.cloud import storage


def list_silver_dates(bucket: storage.Bucket, month_start: date) -> list[date]:
    """Find the days with a published Silver manifest for this month."""
    prefix = f"transformations/chicago_taxi/trip_date/{month_start:%Y/%m}/"
    dates: set[date] = set()

    for blob in bucket.list_blobs(prefix=prefix):
        relative_name = blob.name.removeprefix(prefix)
        day, separator, filename = relative_name.partition("/")

        if separator and filename == "manifest.json" and len(day) == 2 and day.isdecimal():
            dates.add(month_start.replace(day=int(day)))

    return sorted(dates)


def publish_gold_month(
    bucket: storage.Bucket,
    month_start: date,
    output_dir: Path,
    available_dates: list[date],
    days_in_month: int,
    trip_count: int,
) -> str:
    """Publish both monthly datasets and their coverage manifest."""
    partition = f"month/{month_start:%Y/%m}"
    version = uuid4().hex
    files: dict[str, list[str]] = {}

    for dataset in ("monthly_kpis", "top_pickup_areas"):
        paths = sorted((output_dir / dataset).glob("*.parquet"))
        if not paths:
            raise RuntimeError(f"No Parquet files found for {dataset}")

        files[dataset] = []
        for path in paths:
            object_name = (
                f"gold/chicago_taxi/monthly/{dataset}/{partition}/"
                f"version={version}/{path.name}"
            )
            bucket.blob(object_name).upload_from_filename(str(path))
            files[dataset].append(object_name)

    manifest_name = f"transformations/chicago_taxi/gold/{partition}/manifest.json"

    # Publish the manifest only after both Parquet datasets are available.
    bucket.blob(manifest_name).upload_from_string(
        json.dumps(
            {
                "month": month_start.strftime("%Y-%m"),
                "available_dates": [day.isoformat() for day in available_dates],
                "available_days": len(available_dates),
                "days_in_month": days_in_month,
                "trip_count": trip_count,
                "files": files,
            },
            indent=2,
        ),
        content_type="application/json",
    )

    return manifest_name