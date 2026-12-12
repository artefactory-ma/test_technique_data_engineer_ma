import argparse
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from taxi_lakehouse.storage.gcs import get_bucket
from taxi_lakehouse.storage.gold_reader import download_gold_day


def main() -> None:
    parser = argparse.ArgumentParser(description="Query one published Gold day.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--sql", type=Path, default=Path("queries.sql"))
    args = parser.parse_args()

    sql = args.sql.read_text(encoding="utf-8")
    bucket = get_bucket(
        endpoint=os.environ["STORAGE_EMULATOR_HOST"],
        project=os.environ["GCS_PROJECT"],
        bucket_name=os.environ["GCS_BUCKET"],
    )

    with TemporaryDirectory(prefix="taxi-gold-query-") as directory:
        datasets = download_gold_day(bucket, args.date, Path(directory))

        with duckdb.connect(":memory:") as connection:
            for name, parquet_files in datasets.items():
                connection.read_parquet(parquet_files).create_view(name)

            for statement in connection.extract_statements(sql):
                result = connection.sql(statement.query)
                if result is not None:
                    result.show()


if __name__ == "__main__":
    main()