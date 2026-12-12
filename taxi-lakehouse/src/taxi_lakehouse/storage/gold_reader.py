import json
from datetime import date
from pathlib import Path

from google.cloud import storage

GOLD_ROOT = "transformations/chicago_taxi/gold"
MANIFEST_SUFFIX = "/manifest.json"


def list_published_periods(
    bucket: storage.Bucket,
    *,
    monthly: bool = False,
) -> list[date]:
    """List days or months with a published Gold manifest."""
    partition = "month" if monthly else "trip_date"
    prefix = f"{GOLD_ROOT}/{partition}/"
    periods: set[date] = set()

    for blob in bucket.list_blobs(prefix=prefix):
        if not blob.name.endswith(MANIFEST_SUFFIX):
            continue

        period_path = blob.name.removeprefix(prefix).removesuffix(MANIFEST_SUFFIX)
        iso_date = period_path.replace("/", "-")
        if monthly:
            iso_date = f"{iso_date}-01"

        try:
            periods.add(date.fromisoformat(iso_date))
        except ValueError:
            continue

    return sorted(periods, reverse=True)


def _download_gold_snapshot(
    bucket: storage.Bucket,
    destination: Path,
    manifest_name: str,
    period_field: str,
    expected_period: str,
    kpi_dataset: str,
) -> dict[str, list[str]]:
    """Download the KPI and ranking files from one published snapshot."""
    manifest = json.loads(bucket.blob(manifest_name).download_as_text())
    if manifest[period_field] != expected_period:
        raise ValueError(f"Unexpected period in Gold manifest: {manifest_name}")

    local_files: dict[str, list[str]] = {}

    for dataset in (kpi_dataset, "top_pickup_areas"):
        object_names = manifest["files"][dataset]
        if not object_names:
            raise ValueError(f"No published Parquet files for {dataset}")

        dataset_dir = destination / dataset
        dataset_dir.mkdir(parents=True, exist_ok=True)
        local_files[dataset] = []

        for index, object_name in enumerate(object_names, start=1):
            local_path = dataset_dir / f"part-{index:05d}.parquet"
            bucket.blob(object_name).download_to_filename(str(local_path))
            local_files[dataset].append(str(local_path))

    return local_files


def download_gold_day(
    bucket: storage.Bucket,
    trip_date: date,
    destination: Path,
) -> dict[str, list[str]]:
    """Download the published Gold datasets for one day."""
    return _download_gold_snapshot(
        bucket,
        destination,
        f"{GOLD_ROOT}/trip_date/{trip_date:%Y/%m/%d}/manifest.json",
        "trip_date",
        trip_date.isoformat(),
        "daily_kpis",
    )


def download_gold_month(
    bucket: storage.Bucket,
    month_start: date,
    destination: Path,
) -> dict[str, list[str]]:
    """Download the published Gold datasets for one month."""
    return _download_gold_snapshot(
        bucket,
        destination,
        f"{GOLD_ROOT}/month/{month_start:%Y/%m}/manifest.json",
        "month",
        month_start.strftime("%Y-%m"),
        "monthly_kpis",
    )