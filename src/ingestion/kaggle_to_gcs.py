"""Download the Home Credit Default Risk data from Kaggle and upload it to the bronze bucket.

Run from the project root:
    uv run python src/ingestion/kaggle_to_gcs.py
"""

import logging
import os
import zipfile
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import storage

COMPETITION = "home-credit-default-risk"
LOCAL_DIR = Path("data/raw")          # gitignored, never committed
GCS_PREFIX = "home_credit/raw"        # folder inside the bronze bucket
SKIP_FILES = {"sample_submission.csv"}

log = logging.getLogger(__name__)


def download_from_kaggle(dest: Path) -> list[Path]:
    """Download and unzip the competition files. Returns the CSV paths."""
    from kaggle.api.kaggle_api_extended import KaggleApi

    dest.mkdir(parents=True, exist_ok=True)
    zip_path = dest / f"{COMPETITION}.zip"

    if zip_path.exists():
        log.info("Zip already downloaded, skipping: %s", zip_path)
    else:
        api = KaggleApi()
        api.authenticate()
        log.info("Downloading %s from Kaggle (about 700 MB)...", COMPETITION)
        api.competition_download_files(COMPETITION, path=str(dest), quiet=False)

    with zipfile.ZipFile(zip_path) as zf:
        for member in zf.namelist():
            if not (dest / member).exists():
                log.info("Unzipping %s", member)
                zf.extract(member, dest)

    return sorted(p for p in dest.glob("*.csv") if p.name not in SKIP_FILES)


def upload_to_gcs(files: list[Path], bucket_name: str, project_id: str) -> None:
    """Upload each file, skipping any that is already in the bucket with the same size."""
    bucket = storage.Client(project=project_id).bucket(bucket_name)

    for path in files:
        blob_name = f"{GCS_PREFIX}/{path.name}"
        existing = bucket.get_blob(blob_name)
        if existing is not None and existing.size == path.stat().st_size:
            log.info("Already in GCS, skipping: %s", blob_name)
            continue

        log.info("Uploading %s (%.0f MB)...", path.name, path.stat().st_size / 1e6)
        bucket.blob(blob_name).upload_from_filename(path, timeout=600)

    log.info("Done: %d files in gs://%s/%s/", len(files), bucket_name, GCS_PREFIX)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv()  # reads GCP_PROJECT_ID and GOOGLE_APPLICATION_CREDENTIALS from .env

    project_id = os.environ["GCP_PROJECT_ID"]
    files = download_from_kaggle(LOCAL_DIR)
    upload_to_gcs(files, f"bronze-{project_id}", project_id)


if __name__ == "__main__":
    main()