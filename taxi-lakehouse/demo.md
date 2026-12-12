# Chicago Taxi Lakehouse — Demo Guide

Airflow runs the Bronze, Silver, daily Gold, and monthly Gold tasks. Streamlit displays the published daily and monthly KPIs. A single Airflow run processes one day and refreshes the KPIs for that day’s month.

## 1. Configure the local demo

Prerequisites: Docker with Docker Compose, and internet access to build the images and query the Chicago Taxi Trips API.

Keep `.env` in the `taxi-lakehouse` directory next to `compose.yaml`. This file is **for local testing only**. Add `.env` to `.gitignore` and keep it out of Git. Use `.env.example` to share the configuration template without secrets.

```dotenv
SODA_API_URL=https://data.cityofchicago.org/resource/wrvz-psew.csv
INGESTION_START_DATE=2023-01-01
SODA_PAGE_SIZE=10000

STORAGE_EMULATOR_HOST=http://127.0.0.1:4443
GCS_PROJECT=taxi-local
GCS_BUCKET=taxi-lake
```

## 2. Start the services

From `taxi-lakehouse`, run:

```bash
docker compose up --build -d
```

| Service | URL |
|---|---|
| Airflow | [localhost:8080](http://localhost:8080) |
| Streamlit dashboard | [localhost:8501](http://localhost:8501) |
| GCS object list | [localhost:4443/storage/v1/b/taxi-lake/o](http://localhost:4443/storage/v1/b/taxi-lake/o) |

Airflow generates a password for the `admin` user on first startup. Check the startup logs to find it:

```bash
docker compose logs airflow
```

## 3. Run the pipeline

1. Open **Airflow → DAGs → `chicago_taxi_bronze`**. Enable the DAG if it is paused.
2. Click **Trigger DAG** and leave the configuration empty (`{}`) for a normal run.
3. Open **Graph** and wait for all four tasks to succeed.

| Task | Output |
|---|---|
| `ingest_one_day` | Original CSV pages and a Bronze manifest in GCS |
| `build_silver` | Cleaned trips and rejected rows in Parquet |
| `build_gold` | Daily KPIs and the top pickup areas |
| `build_monthly_gold` | Monthly KPIs and the top pickup areas across all published Silver days in that month |

### How the pipeline tracks the next date

Bronze stores the checkpoint as a JSON object in the GCS bucket:

```text
gs://taxi-lake/ingestion/chicago_taxi/state.json
```

For example, after successfully publishing January 1, 2023, Bronze writes:

```json
{
  "next_date": "2023-01-02"
}
```

- **First run:** If `state.json` is missing, Bronze starts at `INGESTION_START_DATE` from `.env`.
- **Subsequent runs:** Bronze reads `next_date` from `state.json`. Once all CSV pages and the Bronze manifest for that day are published, it advances the checkpoint by one day.
- **Bronze failure before publication:** The checkpoint stays on the same day, so a retry resumes from that date.
- **Silver or Gold failure:** Clear the failed task in the same Airflow run. The downstream tasks receive the date already published by Bronze through XCom. `next_date` may already point to the following day.

To inspect the checkpoint, open the [GCS object list](http://localhost:4443/storage/v1/b/taxi-lake/o) and look for `ingestion/chicago_taxi/state.json`. You can also find the processed date and the saved `next_date` in the `ingest_one_day` task logs.

### Optional: process a specific date

In **Trigger DAG**, provide:

```json
{
  "trip_date": "2023-01-01"
}
```

This processes the requested date and leaves the automatic checkpoint unchanged. For a range, trigger one run per date. Monthly Gold refreshes the relevant month after each successful daily Gold task.

## 4. View daily and monthly results

Open [Streamlit](http://localhost:8501) and click **Refresh published periods**.

- Select **Day** and choose a published date to see its KPIs and top pickup areas.
- Select **Month** and choose a published month to see the aggregate KPIs. The coverage indicator shows how many days contributed, for example **5 of 31 days**.

## 5. Stop and resume the demo

```bash
docker compose down
```

Docker Compose preserves the data volumes, including the GCS checkpoint and Airflow history. To resume with the existing image, run:

```bash
docker compose up -d
```

## 6. Reset the local GCS bucket

**This permanently deletes the local demo data** from the bucket configured by `GCS_BUCKET`, including Bronze, Silver, Gold, all manifests, and `state.json`. The bucket itself and Airflow run history are preserved.

With the services running, wait for active DAG runs to finish. Then run this from `taxi-lakehouse`:

```bash
docker compose exec -T airflow \
  uv run --project /opt/taxi --no-sync python - <<'PY'
import os

from taxi_lakehouse.storage.gcs import get_bucket

endpoint = os.environ["STORAGE_EMULATOR_HOST"]
if endpoint != "http://gcs:4443":
    raise SystemExit("This reset is only for the local Docker Compose GCS emulator.")

bucket = get_bucket(endpoint, os.environ["GCS_PROJECT"], os.environ["GCS_BUCKET"])

if bucket.exists():
    objects = list(bucket.list_blobs())
    for blob in objects:
        blob.delete()
    print(f"Deleted {len(objects)} object(s) from gs://{bucket.name}")
else:
    print(f"Bucket gs://{bucket.name} does not exist yet.")
PY
```

Verify that the [GCS object list](http://localhost:4443/storage/v1/b/taxi-lake/o) is empty. Then trigger a **new** Airflow run with `{}`. Without `state.json`, Bronze starts again at `INGESTION_START_DATE`. After Gold succeeds, refresh the dashboard to see the new results.

## 7. Enterprise architecture improvements

- Use Terraform to provision and version the GCP infrastructure, including Cloud Storage buckets, BigQuery datasets, service accounts, IAM permissions, and the managed Airflow environment.
- Use managed Cloud Storage for Bronze. Preserve raw CSVs and manifests so historical days can be replayed from the original inputs.
- Run PySpark on managed Spark and read from and write to Cloud Storage directly. Keep trip validation, typing, and deduplication in Silver.
- Load validated Silver data into BigQuery and use **dbt or Dataform** to build the daily and monthly Gold models. Airflow triggers the selected SQL workflow after Silver is published.
- Build monthly KPIs from daily aggregates. Keep sums and counts for weighted averages, full pickup-area counts for monthly rankings, and daily taxi IDs for exact monthly distinct counts.
- Serve Gold from BigQuery through shared datasets for Streamlit and other BI tools. Show the number of days covered in each monthly result.
- Track processing status by date, protect the ingestion checkpoint against concurrent updates, and run historical backfills independently from regular ingestion.
- Use dbt tests or Dataform assertions to validate schema, key uniqueness, and required fields. Monitor data freshness, rejected rows, and row-count reconciliation.
- Store secrets in Secret Manager and use least-privilege service accounts. Run transformation tests and Terraform checks in CI before deployment.