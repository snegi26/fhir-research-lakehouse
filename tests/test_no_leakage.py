"""M6 acceptance: every feature's source timestamp is on or before discharge (gold and research zones)."""

from __future__ import annotations

from typing import Any

import pytest

from frl.config import Settings
from frl.spark import table_path

pytestmark = pytest.mark.spark

AUDIT_COLUMNS = ("prior_enc_max_ts", "cond_max_ts", "obs_max_ts", "med_max_ts")


@pytest.fixture(scope="module")
def spark(settings: Settings, lakehouse_spark: Any) -> Any:
    if not (table_path(settings, "gold.readmission_cohort") / "_delta_log").exists():
        pytest.skip("gold.readmission_cohort not built")
    return lakehouse_spark


@pytest.mark.parametrize("table", ["gold.readmission_cohort", "research.readmission_cohort"])
@pytest.mark.parametrize("column", AUDIT_COLUMNS)
def test_feature_timestamps_not_after_discharge(spark: Any, settings: Settings, table: str, column: str) -> None:
    if not (table_path(settings, table) / "_delta_log").exists():
        pytest.skip(f"{table} not built")
    late = spark.sql(f"SELECT COUNT(*) FROM {table} WHERE {column} > discharge_ts").collect()[0][0]
    assert late == 0


def test_prior_encounters_precede_admission(spark: Any) -> None:
    late = spark.sql("SELECT COUNT(*) FROM gold.readmission_cohort WHERE prior_enc_max_ts >= admit_ts").collect()[0][0]
    assert late == 0


def test_label_window(spark: Any, settings: Settings) -> None:
    days = settings.ml.readmission_window_days
    bad = spark.sql(
        f"""SELECT COUNT(*) FROM gold.readmission_cohort WHERE readmit_30d = 1 AND
            (readmit_ts <= discharge_ts OR readmit_ts > discharge_ts + INTERVAL {days} DAYS)"""
    ).collect()[0][0]
    assert bad == 0


def test_model_features_are_audited() -> None:
    """Every model feature is either static at discharge or covered by a leakage-audit timestamp."""
    from frl.ml.features import FEATURE_TIMESTAMP

    for feature, audit_col in FEATURE_TIMESTAMP.items():
        assert audit_col in (*AUDIT_COLUMNS, "discharge_ts"), feature
