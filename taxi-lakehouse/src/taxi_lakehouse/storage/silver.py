import json
from datetime import date
from pathlib import Path
from uuid import uuid4

from google.cloud import storage


def publish_silver_day(
    bucket: storage.Bucket,
    trip_date: date,
    output_dir: Path,
    counts: dict[str, int],
) -> str:
    """Upload both Parquet datasets before publishing the daily manifest."""
    partition = f"chicago_taxi/trip_date/{trip_date:%Y/%m/%d}"
    version = uuid4().hex
    files: dict[str, list[str]] = {"trips": [], "rejects": []}

    for dataset, prefix in (
        ("trips", f"silver/{partition}"),
        ("rejects", f"silver/rejects/{partition}"),
    ):
        paths = sorted((output_dir / dataset).glob("*.parquet"))
        if not paths:
            raise RuntimeError(f"No Parquet files found for {dataset}")

        for path in paths:
            object_name = f"{prefix}/version={version}/{path.name}"
            bucket.blob(object_name).upload_from_filename(str(path))
            files[dataset].append(object_name)

    manifest_name = f"transformations/{partition}/manifest.json"

    # A rerun replaces this pointer only after the new files are available.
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