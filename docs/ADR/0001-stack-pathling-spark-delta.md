# ADR 0001: Stack: Pathling 10 on Spark 4.0 with Delta 4.0, Python 3.12

- Status: accepted
- Date: 2026-12-08

## Context

The spec asks for Pathling (SQL on FHIR views), Spark pinned to what Pathling requires, and `delta-spark`
matched to that Spark version.

## Decision

- `pathling==10.0.0` requires `pyspark>=4.0,<4.1`. Pinned `pyspark==4.0.1` and `delta-spark==4.0.1`
  (Delta 4.0.x targets Spark 4.0). Pathling 10 adds the matching `io.delta:delta-spark_2.13` and its
  own `library-runtime` jar through `spark.jars.packages`; `make setup` starts one session to cache them
  in `~/.ivy2`, so later runs make no network calls.
- Python 3.12 (`requires-python >=3.11,<3.13`): PySpark 4.0 supports it, and pandas is held at 2.3.x,
  the range PySpark 4.0 is tested with.
- Spark 4 needs Java 17 or later, but Pathling 10 ships Java 21 bytecode, so Java 21 (Temurin) is the minimum. This deviates from the spec's Java 17; CI uses Temurin 21.
- Terminology services are disabled (`enable_terminology=False`): the pipeline must not call the
  public Ontoserver at runtime.

## Consequences

Upgrading Pathling means re-checking its Spark range and moving Spark and Delta together.
