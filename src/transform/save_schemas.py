"""Guess each table's column types once and save them as JSON files."""
import json
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"
SCHEMA_DIR = Path(__file__).resolve().parent / "schemas"

TABLES = [
    "application_train",
    "bureau",
    "bureau_balance",
    "previous_application",
    "installments_payments",
    "POS_CASH_balance",
    "credit_card_balance",
]


def main() -> None:
    spark = (
        SparkSession.builder.appName("save-schemas")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    SCHEMA_DIR.mkdir(exist_ok=True)

    for table in TABLES:
        csv_path = RAW_DIR / f"{table}.csv"
        schema = spark.read.csv(str(csv_path), header=True, inferSchema=True).schema
        out_path = SCHEMA_DIR / f"{table.lower()}.json"
        out_path.write_text(json.dumps(schema.jsonValue(), indent=2) + "\n")
        print(f"{table}: {len(schema)} columns saved")

    spark.stop()


if __name__ == "__main__":
    main()