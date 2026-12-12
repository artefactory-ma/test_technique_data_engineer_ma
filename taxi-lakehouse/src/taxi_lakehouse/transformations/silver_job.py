import argparse
import logging
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from taxi_lakehouse.logging_config import configure_logging
from taxi_lakehouse.storage.bronze import download_bronze_day
from taxi_lakehouse.storage.gcs import get_bucket
from taxi_lakehouse.storage.silver import publish_silver_day
from taxi_lakehouse.transformations.silver import classify_trips

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Silver for one Bronze day.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    trip_date = parser.parse_args().date

    configure_logging()

    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    with TemporaryDirectory(prefix="taxi-silver-") as directory:
        workspace = Path(directory)
        csv_paths = download_bronze_day(bucket, trip_date, workspace / "bronze")
        output_dir = workspace / "silver"

        spark = (
            SparkSession.builder
            .appName("chicago-taxi-silver")
            .master("local[2]")
            .getOrCreate()
        )

        try:
            spark.sparkContext.setLogLevel("WARN")
            bronze = spark.read.csv(
                csv_paths,
                header=True,
                inferSchema=False,
                enforceSchema=False,
                mode="FAILFAST",
            )

            bronze_rows = bronze.count()
            classified = classify_trips(bronze, trip_date).cache()

            accepted = classified.where(F.col("reject_reason").isNull())
            rejected = classified.where(F.col("reject_reason").isNotNull())

            accepted_rows = accepted.count()
            rejected_rows = rejected.count()
            duplicate_rows = bronze_rows - classified.count()

            if bronze_rows != accepted_rows + rejected_rows + duplicate_rows:
                raise RuntimeError("Bronze and Silver row counts do not reconcile")

            counts = {
                "bronze_rows": bronze_rows,
                "accepted_rows": accepted_rows,
                "rejected_rows": rejected_rows,
                "exact_duplicate_rows": duplicate_rows,
                "negative_total_rows": accepted.where(F.col("trip_total") < 0).count(),
            }
            logger.info("Silver quality | trip_date=%s | %s", trip_date, counts)

            accepted.drop("raw", "reject_reason").coalesce(1).write.parquet(
                str(output_dir / "trips")
            )
            rejected.select("raw.*", "reject_reason").coalesce(1).write.parquet(
                str(output_dir / "rejects")
            )

            manifest = publish_silver_day(bucket, trip_date, output_dir, counts)
            logger.info("Published Silver manifest | gs://%s/%s", bucket.name, manifest)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()