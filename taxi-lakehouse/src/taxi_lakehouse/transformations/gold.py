from datetime import date

from pyspark.sql import DataFrame, Window, functions as F


def build_daily_kpis(trips: DataFrame, trip_date: date) -> DataFrame:
    """Build one KPI row for the requested day."""
    miles = F.col("trip_miles")
    valid_miles = F.when((miles > 0) & (miles < float("inf")), miles)

    return trips.agg(
        F.count("*").alias("trip_count"),
        F.countDistinct("taxi_id").alias("active_taxi_count"),
        F.sum("trip_total").alias("reported_trip_total_usd"),
        F.round(F.avg("trip_total"), 2).alias("avg_reported_trip_total_usd"),
        F.count("trip_total").alias("trips_with_reported_total"),
        F.round(F.avg("trip_seconds"), 2).alias("avg_trip_seconds"),
        F.count("trip_seconds").alias("trips_with_valid_duration"),
        F.round(F.avg(valid_miles), 2).alias("avg_trip_miles"),
        F.count(
            F.when(F.col("pickup_community_area").isNull(), 1)
        ).alias("unknown_pickup_count"),
    ).withColumn("trip_date", F.lit(trip_date)).select(
        "trip_date",
        "trip_count",
        "active_taxi_count",
        "reported_trip_total_usd",
        "avg_reported_trip_total_usd",
        "trips_with_reported_total",
        "avg_trip_seconds",
        "trips_with_valid_duration",
        "avg_trip_miles",
        "unknown_pickup_count",
    )


def build_top_pickup_areas(trips: DataFrame) -> DataFrame:
    """Rank up to ten known pickup areas per day by trip count."""
    area_counts = (
        trips.where(F.col("pickup_community_area").isNotNull())
        .groupBy("trip_date", "pickup_community_area")
        .agg(F.count("*").alias("trip_count"))
    )

    ranking = Window.partitionBy("trip_date").orderBy(
        F.desc("trip_count"),
        F.asc("pickup_community_area"),
    )

    return (
        area_counts.withColumn("pickup_rank", F.row_number().over(ranking))
        .where(F.col("pickup_rank") <= 10)
        .select("trip_date", "pickup_rank", "pickup_community_area", "trip_count")
    )