import csv
import io
import logging
import os
import ssl
from collections.abc import Iterator
from datetime import date, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import truststore

logger = logging.getLogger(__name__)


def iter_trip_pages(trip_date: date, page_size: int) -> Iterator[bytes]:
    """Yield the original CSV bytes for each page of a single day."""
    if page_size < 1:
        raise ValueError("SODA_PAGE_SIZE must be greater than zero")

    api_url = os.environ["SODA_API_URL"]
    end_date = trip_date + timedelta(days=1)
    tls_context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    headers = {"Accept": "text/csv"}
    if token := os.getenv("SODA_APP_TOKEN"):
        headers["X-App-Token"] = token

    offset = 0
    page_number = 1
    total_rows = 0

    logger.info("Starting SODA extraction for %s | page_size=%d", trip_date, page_size)

    while True:
        query = urlencode({
            "$where": (
                f"trip_start_timestamp >= '{trip_date}T00:00:00' "
                f"AND trip_start_timestamp < '{end_date}T00:00:00'"
            ),
            "$order": "trip_start_timestamp ASC, trip_id ASC",
            "$limit": page_size,
            "$offset": offset,
        })

        logger.info("Requesting page %d | offset=%d", page_number, offset)

        request = Request(f"{api_url}?{query}", headers=headers)
        with urlopen(request, timeout=30, context=tls_context) as response:
            payload = response.read()

        rows = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""))
        if "trip_id" not in (rows.fieldnames or []):
            raise ValueError(f"Unexpected CSV header at offset {offset}")

        row_count = sum(1 for _ in rows)
        total_rows += row_count

        logger.info(
            "Received page %d | rows=%d | total_rows=%d",
            page_number,
            row_count,
            total_rows,
        )

        if row_count > 0:
            yield payload

        if row_count < page_size:
            break

        offset += page_size
        page_number += 1

    logger.info("Finished SODA extraction for %s | total_rows=%d", trip_date, total_rows)