import argparse
import logging
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from taxi_lakehouse.storage.bronze import download_bronze_day
from taxi_lakehouse.storage.gcs import get_bucket

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect one published Bronze day.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )

    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    with TemporaryDirectory(prefix="taxi-bronze-") as directory:
        csv_files = download_bronze_day(bucket, args.date, Path(directory))

        spark = (
            SparkSession.builder
            .appName("chicago-taxi-bronze-inspection")
            .master("local[2]")
            .getOrCreate()
        )

        try:
            spark.sparkContext.setLogLevel("WARN")

            trips = spark.read.csv(
                csv_files,
                header=True,
                inferSchema=False,
                enforceSchema=False,
                mode="FAILFAST",
            )

            logger.info(
                "Bronze trip_date=%s | files=%d | rows=%d | columns=%d",
                args.date,
                len(csv_files),
                trips.count(),
                len(trips.columns),
            )

            trips.printSchema()
            trips.select(
                "trip_id",
                "trip_start_timestamp",
                "trip_seconds",
                "pickup_community_area",
                "trip_total",
            ).show(5, truncate=False)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()