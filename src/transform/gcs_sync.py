"""Copy files between the GCS buckets and this computer."""
import logging
from pathlib import Path

from google.cloud import storage

log = logging.getLogger(__name__)


def download_if_needed(bucket: storage.Bucket, blob_name: str, local_path: Path) -> None:
    """Get a file from the bucket, unless the same size is already here."""
    blob = bucket.get_blob(blob_name)
    if blob is None:
        raise FileNotFoundError(f"gs://{bucket.name}/{blob_name} does not exist")
    if local_path.exists() and local_path.stat().st_size == blob.size:
        log.info("Local copy matches bronze, no download: %s", local_path.name)
        return
    log.info("Downloading %s (%.0f MB)...", local_path.name, blob.size / 1e6)
    local_path.parent.mkdir(parents=True, exist_ok=True)
    blob.download_to_filename(local_path, timeout=600)


def replace_folder(bucket: storage.Bucket, local_dir: Path, prefix: str) -> None:
    """Delete the old Parquet files in a bucket folder, then upload the new ones."""
    for blob in bucket.list_blobs(prefix=f"{prefix}/"):
        blob.delete()
    files = sorted(local_dir.glob("*.parquet"))
    for path in files:
        bucket.blob(f"{prefix}/{path.name}").upload_from_filename(path, timeout=600)
    log.info("Uploaded %d files to gs://%s/%s/", len(files), bucket.name, prefix)