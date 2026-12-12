import argparse
import logging
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_lakehouse.logging_config import configure_logging
from taxi_lakehouse.storage.gcs import get_bucket
from taxi_lakehouse.storage.gold import download_silver_trips, publish_gold_day
from taxi_lakehouse.transformations.gold import (
    build_daily_kpis,
    build_top_pickup_areas,
)

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold for one Silver day.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    trip_date = parser.parse_args().date

    configure_logging()

    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    with TemporaryDirectory(prefix="taxi-gold-") as directory:
        workspace = Path(directory)
        parquet_paths, expected_rows = download_silver_trips(
            bucket, trip_date, workspace / "silver"
        )
        output_dir = workspace / "gold"

        spark = (
            SparkSession.builder
            .appName("chicago-taxi-gold")
            .master("local[2]")
            .getOrCreate()
        )

        try:
            spark.sparkContext.setLogLevel("WARN")
            trips = spark.read.parquet(*parquet_paths).cache()

            wrong_date = ~F.col("trip_date").eqNullSafe(F.lit(trip_date))
            if trips.where(wrong_date).take(1):
                raise ValueError(f"Silver contains trips outside {trip_date}")

            daily_kpis = build_daily_kpis(trips, trip_date)
            top_pickup_areas = build_top_pickup_areas(trips)

            kpis = daily_kpis.first()
            if kpis.trip_count != expected_rows:
                raise RuntimeError(
                    f"Trip count mismatch for {trip_date}: "
                    f"Silver={expected_rows}, Gold={kpis.trip_count}"
                )

            counts = {
                "silver_rows": expected_rows,
                "daily_kpi_rows": 1,
                "ranked_pickup_areas": top_pickup_areas.count(),
            }

            logger.info("Gold KPIs | %s", kpis.asDict())
            top_pickup_areas.orderBy("pickup_rank").show(10, truncate=False)

            daily_kpis.coalesce(1).write.parquet(str(output_dir / "daily_kpis"))
            top_pickup_areas.coalesce(1).write.parquet(
                str(output_dir / "top_pickup_areas")
            )

            manifest = publish_gold_day(bucket, trip_date, output_dir, counts)
            logger.info("Published Gold manifest | gs://%s/%s", bucket.name, manifest)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()