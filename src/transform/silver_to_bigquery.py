"""Load the silver Parquet files from GCS into the BigQuery dataset `silver`.

Run from the project root:
    uv run python src/transform/silver_to_bigquery.py
"""
import logging
import os

from dotenv import load_dotenv
from google.cloud import bigquery

from save_schemas import TABLES

DATASET = "silver"

log = logging.getLogger(__name__)


def load_table(client: bigquery.Client, uri: str, table_id: str) -> None:
    """Replace a BigQuery table with the Parquet files in a bucket folder."""
    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    client.load_table_from_uri(uri, table_id, job_config=config).result()

    table = client.get_table(table_id)
    log.info(
        "%s: %s rows, %d columns, %.0f MB",
        table.table_id, f"{table.num_rows:,}", len(table.schema), table.num_bytes / 1e6,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv()

    project_id = os.environ["GCP_PROJECT_ID"]
    client = bigquery.Client(project=project_id, location=os.environ["GCP_REGION"])

    for table in TABLES:
        name = table.lower()
        uri = f"gs://silver-{project_id}/home_credit/{name}/*.parquet"
        load_table(client, uri, f"{project_id}.{DATASET}.{name}")


if __name__ == "__main__":
    main()