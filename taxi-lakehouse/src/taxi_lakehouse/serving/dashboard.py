import json
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import streamlit as st
from google.api_core.exceptions import NotFound

from taxi_lakehouse.storage.gcs import get_bucket
from taxi_lakehouse.storage.gold_reader import (
    download_gold_day,
    download_gold_month,
    list_published_periods,
)


def format_metric(value, pattern: str, suffix: str = "") -> str:
    """Display a formatted metric or a dash when it is unavailable."""
    return "—" if value is None else f"{format(value, pattern)}{suffix}"


def format_currency(value) -> str:
    """Format a reported amount in USD."""
    return "—" if value is None else f"${value:,.2f}"


def format_rate(count: int, total: int) -> str:
    """Format a share of the trips in the selected period."""
    return f"{count / total:.2%}" if total else "—"


st.set_page_config(page_title="Chicago Taxi KPIs", layout="wide")
st.title("Chicago Taxi KPIs")

view = st.radio("View", options=("Day", "Month"), horizontal=True)
monthly = view == "Month"
st.button("Refresh published periods")

bucket = get_bucket(
    endpoint=os.environ["STORAGE_EMULATOR_HOST"],
    project=os.environ["GCS_PROJECT"],
    bucket_name=os.environ["GCS_BUCKET"],
)

try:
    periods = list_published_periods(bucket, monthly=monthly)
except NotFound:
    periods = []

if not periods:
    st.info(f"No {view.lower()} Gold data published yet.")
    st.stop()

period = st.selectbox(
    "Trip month" if monthly else "Trip date",
    options=periods,
    format_func=(lambda day: day.strftime("%Y-%m")) if monthly else date.isoformat,
    key="gold_month" if monthly else "gold_day",
)

download = download_gold_month if monthly else download_gold_day
kpi_dataset = "monthly_kpis" if monthly else "daily_kpis"

with TemporaryDirectory(prefix="taxi-dashboard-") as directory:
    try:
        datasets = download(bucket, period, Path(directory))
    except NotFound:
        st.warning("The selected Gold data is unavailable. Refresh the published periods.")
        st.stop()

    with duckdb.connect(":memory:") as connection:
        for name, parquet_files in datasets.items():
            connection.read_parquet(parquet_files).create_view(name)

        kpi_table = connection.table(kpi_dataset)
        rows = kpi_table.limit(1).fetchall()
        if not rows:
            st.warning("No KPI row was published for the selected period.")
            st.stop()

        kpis = dict(zip(kpi_table.columns, rows[0], strict=True))
        pickup_areas = connection.table("top_pickup_areas").order("pickup_rank").df()

if monthly:
    available_days = kpis["available_days"]
    days_in_month = kpis["days_in_month"]
    coverage = f"Coverage: {available_days} of {days_in_month} days available."
    if available_days < days_in_month:
        st.info(coverage)
    else:
        st.caption(coverage)

trip_count = kpis["trip_count"]
average_seconds = kpis["avg_trip_seconds"]
average_minutes = average_seconds / 60 if average_seconds is not None else None

trips, taxis, total = st.columns(3)
trips.metric("Trips", f"{trip_count:,}")
taxis.metric("Active taxis", format_metric(kpis.get("active_taxi_count"), ","))
total.metric("Reported trip total", format_currency(kpis["reported_trip_total_usd"]))

avg_total, duration, distance = st.columns(3)
avg_total.metric(
    "Average reported trip total",
    format_currency(kpis.get("avg_reported_trip_total_usd")),
)
duration.metric("Average duration", format_metric(average_minutes, ".2f", " min"))
distance.metric(
    "Average distance",
    format_metric(kpis.get("avg_trip_miles"), ",.2f", " mi"),
)

with st.expander("Data quality", expanded=True):
    amounts, durations, unknown = st.columns(3)
    amounts.metric(
        "Trips with a reported total",
        format_rate(kpis["trips_with_reported_total"], trip_count),
    )
    durations.metric(
        "Trips with a valid duration",
        format_rate(kpis["trips_with_valid_duration"], trip_count),
    )
    unknown.metric(
        "Trips with an unknown pickup area",
        format_rate(kpis["unknown_pickup_count"], trip_count),
    )

    if not monthly:
        silver_manifest = (
            f"transformations/chicago_taxi/trip_date/{period:%Y/%m/%d}/manifest.json"
        )
        try:
            silver = json.loads(bucket.blob(silver_manifest).download_as_text())
        except NotFound:
            st.caption("Silver quality counters are unavailable for this date.")
        else:
            counts = silver["counts"]
            st.caption(
                f"Latest Silver publication: {counts['rejected_rows']:,} rejected rows "
                f"and {counts['exact_duplicate_rows']:,} exact duplicate copies removed."
            )

st.subheader("Top pickup areas")

if pickup_areas.empty:
    st.info("No trips with a known pickup area for this period.")
else:
    chart = pickup_areas.assign(
        area=pickup_areas["pickup_community_area"].astype(str)
    )
    st.bar_chart(
        chart,
        x="area",
        y="trip_count",
        x_label="Pickup community area",
        y_label="Trips",
        sort=False,
    )
    st.dataframe(
        pickup_areas[["pickup_rank", "pickup_community_area", "trip_count"]],
        hide_index=True,
    )