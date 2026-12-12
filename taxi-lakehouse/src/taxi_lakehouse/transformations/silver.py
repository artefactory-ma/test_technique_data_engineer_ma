from datetime import date

from pyspark.sql import DataFrame, Window, functions as F

SILVER_TYPES = {
    "trip_id": "string",
    "taxi_id": "string",
    "trip_start_timestamp": "timestamp_ntz",
    "trip_end_timestamp": "timestamp_ntz",
    "trip_seconds": "int",
    "trip_miles": "double",
    "pickup_census_tract": "string",
    "dropoff_census_tract": "string",
    "pickup_community_area": "int",
    "dropoff_community_area": "int",
    "fare": "decimal(18,2)",
    "tips": "decimal(18,2)",
    "tolls": "decimal(18,2)",
    "extras": "decimal(18,2)",
    "trip_total": "decimal(18,2)",
    "payment_type": "string",
    "company": "string",
    "pickup_centroid_latitude": "double",
    "pickup_centroid_longitude": "double",
    "pickup_centroid_location": "string",
    "dropoff_centroid_latitude": "double",
    "dropoff_centroid_longitude": "double",
    "dropoff_centroid_location": "string",
}


def classify_trips(bronze: DataFrame, trip_date: date) -> DataFrame:
    """Remove exact copies, type the data, and classify each remaining row."""
    missing = set(SILVER_TYPES) - set(bronze.columns)
    if missing:
        raise ValueError(f"Missing Bronze columns: {sorted(missing)}")

    # Compare source values before trimming or casting.
    raw = bronze.select(*SILVER_TYPES).dropDuplicates()
    raw_fields = F.struct(*(F.col(name) for name in SILVER_TYPES))

    typed_columns = []
    for name, data_type in SILVER_TYPES.items():
        if data_type == "string":
            value = F.trim(F.col(name))
            typed_columns.append(F.when(value != "", value).alias(name))
        else:
            typed_columns.append(
                F.expr(f"try_cast(`{name}` AS {data_type})").alias(name)
            )

    trips = raw.select(raw_fields.alias("raw"), *typed_columns)
    trips = trips.withColumn("trip_date", F.to_date("trip_start_timestamp"))
    trips = trips.withColumn(
        "trip_seconds",
        F.when(F.col("trip_seconds") > 0, F.col("trip_seconds")),
    )

    for name in ("pickup_community_area", "dropoff_community_area"):
        trips = trips.withColumn(name, F.when(F.col(name).between(1, 77), F.col(name)))

    by_trip_id = Window.partitionBy("trip_id")
    versions = F.count("*").over(by_trip_id)

    return trips.withColumn(
        "reject_reason",
        F.when(F.col("trip_id").isNull(), "missing_trip_id")
        .when(versions > 1, "conflicting_trip_id")
        .when(F.col("trip_start_timestamp").isNull(), "invalid_start_timestamp")
        .when(F.col("trip_date") != F.lit(trip_date), "outside_manifest_date"),
    )