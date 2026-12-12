SELECT
    trip_date,
    trip_count,
    reported_trip_total_usd,
    trips_with_reported_total,
    ROUND(avg_trip_seconds / 60.0, 2) AS avg_trip_minutes,
    trips_with_valid_duration,
    unknown_pickup_count
FROM daily_kpis
ORDER BY trip_date;

SELECT
    trip_date,
    pickup_rank,
    pickup_community_area,
    trip_count
FROM top_pickup_areas
ORDER BY trip_date, pickup_rank;