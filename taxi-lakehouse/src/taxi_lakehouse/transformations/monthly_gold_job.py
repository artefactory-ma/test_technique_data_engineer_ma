import argparse
import logging
import os
from calendar import monthrange
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.logging_config import configure_logging
from taxi_lakehouse.storage.gcs import get_bucket
from taxi_lakehouse.storage.gold import download_silver_trips
from taxi_lakehouse.storage.monthly import list_silver_dates, publish_gold_month
from taxi_lakehouse.transformations.gold import (
    build_daily_kpis,
    build_top_pickup_areas,
)

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold KPIs for one month.")
    parser.add_argument("--month", required=True, help="Month in YYYY-MM format")
    args = parser.parse_args()

    try:
        month_start = date.fromisoformat(f"{args.month}-01")
    except ValueError:
        parser.error("--month must use YYYY-MM format")

    configure_logging()

    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    available_dates = list_silver_dates(bucket, month_start)
    if not available_dates:
        raise RuntimeError(f"No Silver days published for {args.month}")

    days_in_month = monthrange(month_start.year, month_start.month)[1]
    logger.info(
        "Building monthly Gold | month=%s | available_days=%d/%d",
        args.month,
        len(available_dates),
        days_in_month,
    )

    with TemporaryDirectory(prefix="taxi-monthly-gold-") as directory:
        workspace = Path(directory)
        parquet_paths: list[str] = []
        expected_rows = 0

        for trip_date in available_dates:
            files, accepted_rows = download_silver_trips(
                bucket, trip_date, workspace / "silver" / trip_date.isoformat()
            )
            parquet_paths.extend(files)
            expected_rows += accepted_rows

        spark = (
            SparkSession.builder
            .appName("chicago-taxi-monthly-gold")
            .master("local[2]")
            .getOrCreate()
        )

        try:
            spark.sparkContext.setLogLevel("WARN")
            trips = spark.read.parquet(*parquet_paths).cache()

            valid_date = F.col("trip_date").isin(*available_dates)
            if trips.where(F.col("trip_date").isNull() | ~valid_date).take(1):
                raise ValueError(f"Silver contains trips outside the selected days for {args.month}")

            monthly_kpis = (
                build_daily_kpis(trips, month_start)
                .withColumnRenamed("trip_date", "month_start")
                .withColumn("available_days", F.lit(len(available_dates)))
                .withColumn("days_in_month", F.lit(days_in_month))
            )

            # Use the month as the grouping key for the pickup-area ranking.
            monthly_trips = trips.withColumn("trip_date", F.lit(month_start))
            top_pickup_areas = build_top_pickup_areas(monthly_trips).withColumnRenamed(
                "trip_date", "month_start"
            )

            kpis = monthly_kpis.first()
            if kpis.trip_count != expected_rows:
                raise RuntimeError(
                    f"Trip count mismatch for {args.month}: "
                    f"Silver={expected_rows}, Gold={kpis.trip_count}"
                )

            logger.info("Monthly Gold KPIs | %s", kpis.asDict())
            top_pickup_areas.orderBy("pickup_rank").show(10, truncate=False)

            output_dir = workspace / "gold"
            monthly_kpis.coalesce(1).write.parquet(str(output_dir / "monthly_kpis"))
            top_pickup_areas.coalesce(1).write.parquet(
                str(output_dir / "top_pickup_areas")
            )

            manifest = publish_gold_month(
                bucket,
                month_start,
                output_dir,
                available_dates,
                days_in_month,
                kpis.trip_count,
            )
            logger.info("Published monthly Gold manifest | gs://%s/%s", bucket.name, manifest)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()