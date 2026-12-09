"""M4 acceptance: no direct identifier survives into the research zone; k >= threshold; audit log written."""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from frl.config import Settings
from frl.deid import DIRECT_IDENTIFIERS
from frl.spark import table_path

pytestmark = pytest.mark.spark

UUID_PREFIX = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}")
RESEARCH_TABLES = (
    "patient",
    "encounter",
    "condition",
    "observation_labs",
    "observation_vitals",
    "medication_request",
    "procedure",
    "readmission_cohort",
    "visit",
    "patient_visit_summary",
)


@pytest.fixture(scope="module")
def spark(settings: Settings, lakehouse_spark: Any) -> Any:
    if not (table_path(settings, "research.readmission_cohort") / "_delta_log").exists():
        pytest.skip("research.readmission_cohort not built")
    return lakehouse_spark


@pytest.fixture(scope="module")
def identifiers(spark: Any) -> dict[str, set[str]]:
    rows = spark.table("silver.patient_v").collect()
    values = {col: {r[col] for r in rows if r[col]} for col in DIRECT_IDENTIFIERS}
    values["patient_id"] = {r["id"].split("/", 1)[1] for r in rows}
    return values


def _string_values(spark: Any, table: str) -> set[str]:
    df = spark.table(f"research.{table}")
    cols = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
    out: set[str] = set()
    for col in cols:
        out |= {r[0] for r in df.select(col).distinct().collect() if r[0] is not None}
    return out


def test_no_direct_identifier_columns(spark: Any) -> None:
    for table in RESEARCH_TABLES:
        cols = set(spark.table(f"research.{table}").columns)
        assert not cols & set(DIRECT_IDENTIFIERS), (table, cols & set(DIRECT_IDENTIFIERS))
        assert "birth_date" not in cols


@pytest.mark.parametrize("table", RESEARCH_TABLES)
def test_no_identifier_value_survives(spark: Any, identifiers: dict[str, set[str]], table: str) -> None:
    values = _string_values(spark, table)
    exact = set().union(*identifiers.values())
    assert not values & exact, sorted(values & exact)[:5]
    tokens = {t for v in values for t in re.split(r"[^A-Za-z0-9]+", v) if t}
    name_tokens = identifiers["family_name"] | identifiers["given_name"]
    assert not tokens & name_tokens, sorted(tokens & name_tokens)[:5]
    # Synthea resource ids embed the patient UUID prefix: none may remain.
    prefixes = {pid[:18] for pid in identifiers["patient_id"]}
    found = {m for v in values for m in UUID_PREFIX.findall(v)}
    assert not found & prefixes, sorted(found & prefixes)[:5]


def test_k_anonymity_report(settings: Settings, spark: Any) -> None:
    report = json.loads((settings.path("reports") / "deid_k_report.json").read_text())
    assert report["k_after"] >= settings.deid.k_threshold
    smallest = spark.sql(
        "SELECT MIN(n) FROM (SELECT COUNT(*) n FROM research.patient GROUP BY age_band, sex, region)"
    ).collect()[0][0]
    assert smallest >= settings.deid.k_threshold


def test_ages_top_coded(settings: Settings, spark: Any) -> None:
    top = settings.deid.top_code_age + 1
    for table in ("patient", "readmission_cohort"):
        assert spark.sql(f"SELECT MAX(age_years) FROM research.{table}").collect()[0][0] <= top


def test_dates_shifted(spark: Any) -> None:
    shifted = spark.sql(
        """SELECT COUNT(*) FROM research.readmission_cohort r
           JOIN gold.readmission_cohort g ON g.admit_ts = r.admit_ts AND g.discharge_ts = r.discharge_ts"""
    ).collect()[0][0]
    assert shifted == 0


def test_audit_log_written(settings: Settings) -> None:
    path = settings.path("lakehouse") / "restricted" / "audit" / "extract_audit.jsonl"
    if not path.exists():
        pytest.skip("audit log not written yet (run `make deid`)")
    entries = [json.loads(line) for line in path.read_text().splitlines()]
    targets = {e["target"] for e in entries}
    assert {f"research.{t}" for t in RESEARCH_TABLES} <= targets
    for entry in entries:
        assert {"run_id", "at", "actor", "columns", "row_count"} <= entry.keys()
