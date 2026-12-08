# ADR 0004: Path-based Delta tables in two zones, no Hive metastore

- Status: accepted
- Date: 2026-12-08

## Context

The spec requires bronze/silver/gold Delta tables and two zones (`restricted`, `research`) with
separate paths and Spark schemas, on a laptop.

## Decision

- Each table is a Delta directory: `data/lakehouse/<zone>/<schema>/<table>`. Schemas `bronze`, `silver`,
  `gold`, `restricted` belong to the restricted zone; `research` to the research zone.
- Every Spark session registers the schemas (with their zone `LOCATION`) and all existing Delta
  directories in the in-memory session catalog (`frl.spark.register_tables`). No Derby or Hive
  metastore, so there is no shared state to corrupt between runs.
- Writes use `mode("overwrite")` (idempotent); `gold._lineage` appends one row per output table per run.
- The optional Databricks notebook maps the same schemas to Unity Catalog catalogs.

## Consequences

Zone separation is by path and convention locally; a deployment would enforce it with storage and
catalog permissions (see GOVERNANCE.md).
