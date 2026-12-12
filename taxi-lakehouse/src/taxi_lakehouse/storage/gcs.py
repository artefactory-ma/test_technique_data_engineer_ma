import json
import logging
from collections.abc import Iterable
from datetime import date

from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

logger = logging.getLogger(__name__)


def get_bucket(endpoint: str, project: str, bucket_name: str) -> storage.Bucket:
    """Connect to the local GCS emulator."""
    client = storage.Client(
        project=project,
        client_options={"api_endpoint": endpoint},
        credentials=AnonymousCredentials(),
    )
    return client.bucket(bucket_name)


def write_day(
    bucket: storage.Bucket,
    pages: Iterable[bytes],
    trip_date: date,
) -> int:
    """Write the day's CSV pages and publish its manifest."""
    partition_path = f"chicago_taxi/trip_date/{trip_date:%Y/%m/%d}"
    bronze_prefix = f"bronze/{partition_path}"
    manifest = bucket.blob(f"ingestion/{partition_path}/manifest.json")

    # A previous run may have published the manifest before saving next_date.
    if manifest.exists():
        logger.info("Day %s is already published | manifest=%s", trip_date, manifest.name)
        return 0

    object_names: list[str] = []

    for page_number, payload in enumerate(pages, start=1):
        object_name = f"{bronze_prefix}/page-{page_number:05d}.csv"
        bucket.blob(object_name).upload_from_string(
            payload,
            content_type="text/csv",
        )
        object_names.append(object_name)

        logger.info(
            "Wrote gs://%s/%s | bytes=%d",
            bucket.name,
            object_name,
            len(payload),
        )

    if not object_names:
        raise RuntimeError(f"The API returned no trips for {trip_date}")

    # Publish the manifest only after all CSV pages have been written.
    manifest.upload_from_string(
        json.dumps(
            {"trip_date": trip_date.isoformat(), "files": object_names},
            indent=2,
        ),
        content_type="application/json",
    )

    logger.info("Published gs://%s/%s", bucket.name, manifest.name)
    return len(object_names)