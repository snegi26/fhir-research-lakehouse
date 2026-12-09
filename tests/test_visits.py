"""Visit tables: gold.visit and gold.patient_visit_summary, and their research-zone extracts."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from frl.config import Settings
from frl.deid import RESEARCH_DESCRIPTIONS, load_key, pseudonym
from frl.spark import table_path
from frl.transform import FOLLOWUP_CLASSES, GOLD_DESCRIPTIONS

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark(settings: Settings, lakehouse_spark: Any) -> Any:
    if not (table_path(settings, "gold.visit") / "_delta_log").exists():
        pytest.skip("gold.visit not built (run `make transform`)")
    return lakehouse_spark


def _research(settings: Settings, table: str) -> None:
    if not (table_path(settings, f"research.{table}") / "_delta_log").exists():
        pytest.skip(f"research.{table} not built (run `make deid`)")


def _count(spark: Any, sql: str) -> int:
    return int(spark.sql(sql).collect()[0][0])


@pytest.mark.parametrize("table", ["visit", "patient_visit_summary"])
def test_gold_columns_described(spark: Any, table: str) -> None:
    """The data dictionary has a description for every column."""
    missing = set(spark.table(f"gold.{table}").columns) - set(GOLD_DESCRIPTIONS[table])
    assert not missing, missing


def test_followup_is_first_ambulatory_visit(spark: Any) -> None:
    """No AMB/VR visit starts between an acute visit's end and its recorded follow-up."""
    classes = ", ".join(f"'{c}'" for c in FOLLOWUP_CLASSES)
    earlier = _count(
        spark,
        f"""SELECT COUNT(*) FROM gold.visit v JOIN gold.visit f
              ON f.patient_id = v.patient_id AND f.class_code IN ({classes})
             AND f.period_start >= COALESCE(v.period_end, v.period_start)
             AND (v.next_ambulatory_ts IS NULL OR f.period_start < v.next_ambulatory_ts)
            WHERE v.class_code IN ('IMP', 'EMER')""",
    )
    assert earlier == 0
    non_acute = _count(
        spark,
        "SELECT COUNT(*) FROM gold.visit WHERE class_code NOT IN ('IMP', 'EMER') AND next_ambulatory_ts IS NOT NULL",
    )
    assert non_acute == 0


def test_visit_counts_match_silver(spark: Any) -> None:
    mismatches = _count(
        spark,
        """SELECT COUNT(*) FROM gold.visit v
           LEFT JOIN (SELECT encounter_id, COUNT(DISTINCT id) n FROM silver.condition_v GROUP BY encounter_id) c
             ON c.encounter_id = v.visit_id
           WHERE v.n_conditions <> COALESCE(c.n, 0)""",
    )
    assert mismatches == 0


def test_research_visit_minimized(settings: Settings, spark: Any) -> None:
    _research(settings, "visit")
    cols = set(spark.table("research.visit").columns)
    assert not cols & {"practitioner_id", "service_provider_id"}
    assert _count(spark, "SELECT MAX(age_at_visit) FROM research.visit") <= settings.deid.top_code_age + 1
    # Match each research row to its gold row through the keyed pseudonym (equality joins on timestamps
    # can pair different visits of a patient with recurring appointments), then check the exact shift.
    key = load_key(settings)
    shift = {r.patient_id: r.date_shift_days for r in spark.table("restricted.patient_map").collect()}
    gold = {
        pseudonym(key, "Encounter", r.visit_id): (r.period_start, r.patient_id, r.days_to_ambulatory_followup)
        for r in spark.table("gold.visit")
        .select("visit_id", "patient_id", "period_start", "days_to_ambulatory_followup")
        .collect()
    }
    research = spark.table("research.visit").select("visit_id", "period_start", "days_to_ambulatory_followup").collect()
    assert research
    for r in research:
        start, patient, followup = gold[r.visit_id]
        assert r.period_start == start + timedelta(days=shift[patient])
        assert r.days_to_ambulatory_followup == followup  # date shifting keeps intervals


def test_research_summary_from_shifted_visits(settings: Settings, spark: Any) -> None:
    _research(settings, "patient_visit_summary")
    total = _count(spark, "SELECT SUM(n_visits) FROM research.patient_visit_summary")
    assert total == _count(spark, "SELECT COUNT(*) FROM research.visit WHERE period_start IS NOT NULL")
    by_year = _count(
        spark,
        """SELECT COUNT(*) FROM research.patient_visit_summary s
           FULL OUTER JOIN (SELECT patient_id, YEAR(period_start) y, COUNT(*) n FROM research.visit
                            GROUP BY patient_id, YEAR(period_start)) v
             ON v.patient_id = s.patient_id AND v.y = s.visit_year
           WHERE NOT (s.n_visits <=> v.n)""",
    )
    assert by_year == 0


@pytest.mark.parametrize("table", ["visit", "patient_visit_summary"])
def test_research_columns_described(settings: Settings, spark: Any, table: str) -> None:
    _research(settings, table)
    described = {**GOLD_DESCRIPTIONS[table], **RESEARCH_DESCRIPTIONS[table]}
    missing = set(spark.table(f"research.{table}").columns) - set(described)
    assert not missing, missing
