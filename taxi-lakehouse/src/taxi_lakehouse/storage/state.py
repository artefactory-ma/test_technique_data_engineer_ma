import json
from datetime import date

from google.api_core.exceptions import NotFound
from google.cloud import storage

STATE_OBJECT = "ingestion/chicago_taxi/state.json"


def read_next_date(bucket: storage.Bucket, start_date: date) -> date:
    """Resume from the saved date or use the configured start date."""
    try:
        payload = bucket.blob(STATE_OBJECT).download_as_text()
    except NotFound:
        return start_date

    return date.fromisoformat(json.loads(payload)["next_date"])


def save_next_date(bucket: storage.Bucket, next_date: date) -> None:
    """Save the date to process on the next run."""
    bucket.blob(STATE_OBJECT).upload_from_string(
        json.dumps({"next_date": next_date.isoformat()}, indent=2),
        content_type="application/json",
    )