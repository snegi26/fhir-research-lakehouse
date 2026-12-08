"""Spark + Pathling session and the lakehouse layout (zones, schemas, Delta paths).

Zones (spec M4): everything identifiable lives under ``data/lakehouse/restricted`` (schemas ``bronze``,
``silver``, ``gold``, ``restricted``); de-identified data lives under ``data/lakehouse/research``
(schema ``research``). Tables are path-based Delta tables registered in the session catalog on startup,
so no Hive metastore is needed.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import TYPE_CHECKING

from frl.config import Settings, load_settings

if TYPE_CHECKING:
    from pathling import PathlingContext
    from pyspark.sql import DataFrame, SparkSession

ZONE_OF_SCHEMA = {
    "bronze": "restricted",
    "silver": "restricted",
    "gold": "restricted",
    "restricted": "restricted",
    "research": "research",
}


def table_path(settings: Settings, fq_name: str) -> Path:
    """``silver.patient_v`` -> ``data/lakehouse/restricted/silver/patient_v``."""
    schema, _, table = fq_name.partition(".")
    if schema not in ZONE_OF_SCHEMA or not table:
        raise ValueError(f"unknown table {fq_name!r}")
    return settings.path("lakehouse") / ZONE_OF_SCHEMA[schema] / schema / table


def pathling_context(settings: Settings) -> PathlingContext:
    from pathling import PathlingContext

    os.environ.setdefault("PYSPARK_PYTHON", "python")
    conf = {
        "spark.driver.memory": settings.spark.driver_memory,
        "spark.sql.shuffle.partitions": str(settings.spark.shuffle_partitions),
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.enabled": "false",
        "spark.sql.warehouse.dir": str(settings.path("lakehouse") / "_warehouse"),
        "spark.driver.extraJavaOptions": "-Dderby.system.home=" + str(settings.path("state")),
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
    }
    pc = PathlingContext.create(spark_conf=conf, enable_delta=True, enable_terminology=False)
    pc.spark.sparkContext.setLogLevel("ERROR")
    register_tables(pc.spark, settings)
    return pc


def register_tables(spark: SparkSession, settings: Settings) -> None:
    """Create schemas and register every existing Delta table directory in the session catalog."""
    for schema, zone in ZONE_OF_SCHEMA.items():
        location = settings.path("lakehouse") / zone / schema
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema} LOCATION '{location}'")
        if not location.exists():
            continue
        for table_dir in sorted(p for p in location.iterdir() if (p / "_delta_log").exists()):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {schema}.`{table_dir.name}` USING DELTA LOCATION '{table_dir}'"
            )


def write_table(spark: SparkSession, settings: Settings, df: DataFrame, fq_name: str) -> int:
    """Overwrite a Delta table (idempotent), register it, and return its row count."""
    path = table_path(settings, fq_name)
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path)))
    schema, _, table = fq_name.partition(".")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {schema}.`{table}` USING DELTA LOCATION '{path}'")
    spark.sql(f"REFRESH TABLE {fq_name}")
    count: int = spark.read.format("delta").load(str(path)).count()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark session utilities")
    parser.add_argument("--warm", action="store_true", help="start a session once to cache Maven jars")
    args = parser.parse_args()
    if args.warm:
        pc = pathling_context(load_settings())
        print("Spark", pc.spark.version, "Pathling", pc.version())
        pc.spark.stop()


if __name__ == "__main__":
    main()
