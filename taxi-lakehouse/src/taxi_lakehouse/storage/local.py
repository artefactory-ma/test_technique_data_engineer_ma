from collections.abc import Iterable
from pathlib import Path
from tempfile import TemporaryDirectory


def save_csv_pages(pages: Iterable[bytes], destination: Path) -> int:
    """Save one day of raw CSV pages and return the number of files written."""
    if destination.exists():
        raise FileExistsError(f"Output already exists for this day: {destination}")

    destination.parent.mkdir(parents=True, exist_ok=True)

    page_count = 0
    with TemporaryDirectory(dir=destination.parent, prefix=".extract-") as staging:
        staged_day = Path(staging) / destination.name
        staged_day.mkdir()

        for page_count, payload in enumerate(pages, start=1):
            (staged_day / f"page-{page_count:05d}.csv").write_bytes(payload)

        if page_count == 0:
            raise RuntimeError("The API returned no trips for this day")

        # Publish the day only after all pages have been written successfully.
        staged_day.rename(destination)

    return page_count