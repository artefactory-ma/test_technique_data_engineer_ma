import argparse
import logging
import os
from datetime import date, timedelta

from taxi_lakehouse.ingestion.soda import iter_trip_pages
from taxi_lakehouse.logging_config import configure_logging
from taxi_lakehouse.storage.gcs import get_bucket, write_day
from taxi_lakehouse.storage.state import read_next_date, save_next_date

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest one Chicago taxi day.")
    parser.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()

    configure_logging()

    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    if not bucket.exists():
        bucket.client.create_bucket(bucket, location="US")
        logger.info("Created gs://%s", bucket.name)

    if args.date is None:
        start_date = date.fromisoformat(os.environ["INGESTION_START_DATE"])
        trip_date = read_next_date(bucket, start_date)
    else:
        trip_date = args.date

    page_size = int(os.environ["SODA_PAGE_SIZE"])
    logger.info("Starting Bronze ingestion | trip_date=%s", trip_date)
    page_count = write_day(bucket, iter_trip_pages(trip_date, page_size), trip_date)

    if args.date is None:
        next_date = trip_date + timedelta(days=1)
        save_next_date(bucket, next_date)
        logger.info("Saved ingestion checkpoint | next_date=%s", next_date)

    logger.info(
        "Completed Bronze ingestion | trip_date=%s | new_csv_files=%d",
        trip_date,
        page_count,
    )

    # Return the processed date to Airflow through stdout.
    print(trip_date.isoformat())


if __name__ == "__main__":
    main()