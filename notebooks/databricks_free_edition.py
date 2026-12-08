# Databricks notebook source
# MAGIC %md
# MAGIC # fhir-research-lakehouse on Databricks Free Edition (optional)
# MAGIC
# MAGIC Runs the same SQL on FHIR ViewDefinitions as `make transform`, writing Unity Catalog tables.
# MAGIC Synthetic data only. Prerequisites:
# MAGIC
# MAGIC 1. Upload `data/raw/bulk/fhir/*.ndjson` to a Unity Catalog volume, for example
# MAGIC    `/Volumes/frl/raw/synthea_ndjson/`.
# MAGIC 2. Upload the `views/` folder to `/Volumes/frl/raw/views/`.
# MAGIC 3. Install the `pathling` Python package on the cluster (serverless: `%pip install pathling`).
# MAGIC    Pathling needs its Spark library on the cluster; check the Pathling docs for the Databricks
# MAGIC    runtime that matches your Pathling version.

# COMMAND ----------

# MAGIC %pip install pathling==10.0.0

# COMMAND ----------

import json
from pathlib import Path

from pathling import PathlingContext

CATALOG = "frl"
RAW = "/Volumes/frl/raw/synthea_ndjson"
VIEWS = Path("/Volumes/frl/raw/views")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")  # noqa: F821  (spark is provided by Databricks)
for schema in ("bronze", "silver"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")  # noqa: F821

pc = PathlingContext.create(spark, enable_terminology=False)  # noqa: F821
source = pc.read.ndjson(RAW)

# COMMAND ----------

# Bronze: one table per resource type.
for rtype in source.resource_types():
    source.read(rtype).write.mode("overwrite").saveAsTable(f"{CATALOG}.bronze.{rtype.lower()}")

# COMMAND ----------

# Silver: the same ViewDefinitions as the local pipeline (casting to declared types is left to the
# local pipeline; Unity Catalog stores the view output as strings here).
for path in sorted(VIEWS.glob("*.json")):
    view = json.loads(path.read_text())
    df = source.view(json=path.read_text())
    df.write.mode("overwrite").saveAsTable(f"{CATALOG}.silver.{view['name']}")
    print(view["name"], df.count())
