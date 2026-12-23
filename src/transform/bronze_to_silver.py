"""Clean the bronze CSV files and write them as silver Parquet files.

Run from the project root:
    uv run python src/transform/bronze_to_silver.py
"""
import json
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from cleaning import clean_table
from save_schemas import RAW_DIR, ROOT, SCHEMA_DIR, TABLES

SILVER_DIR = ROOT / "data" / "silver"

log = logging.getLogger(__name__)


def read_bronze(spark: SparkSession, table: str) -> DataFrame:
    """Read a CSV with its saved schema. Stop if the file doesn't match it."""
    schema_text = (SCHEMA_DIR / f"{table.lower()}.json").read_text()
    return spark.read.csv(
        str(RAW_DIR / f"{table}.csv"),
        header=True,
        schema=StructType.fromJson(json.loads(schema_text)),
        enforceSchema=False,
        mode="FAILFAST",
    )


def add_lineage(df: DataFrame, source_file: str) -> DataFrame:
    """Record where each row came from and when it was processed."""
    return df.withColumns({
        "_source_file": F.lit(source_file),
        "_ingested_at": F.current_timestamp(),
    })


def build_silver_table(spark: SparkSession, table: str) -> None:
    """Read, clean, write, then check that no rows were lost."""
    name = table.lower()
    out_path = str(SILVER_DIR / name)

    bronze = read_bronze(spark, table)
    silver = add_lineage(clean_table(bronze, name), f"{table}.csv")
    silver.write.mode("overwrite").parquet(out_path)

    rows_in = bronze.count()
    rows_out = spark.read.parquet(out_path).count()
    if rows_in != rows_out:
        raise ValueError(f"{name}: {rows_in} rows in bronze but {rows_out} in silver")
    log.info("%s: %s rows, OK", name, f"{rows_out:,}")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    spark = (
        SparkSession.builder.appName("bronze-to-silver")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    for table in TABLES:
        build_silver_table(spark, table)
    spark.stop()


if __name__ == "__main__":
    main()