"""Feature definitions for the 30-day readmission model (all computed as of discharge in gold SQL)."""

from __future__ import annotations

from frl.transform import OBS_FEATURES

CATEGORICAL = ["sex", "age_band"]
NUMERIC = [
    "los_days",
    "prior_encounters_12m",
    "prior_inpatient_12m",
    "ed_visits_6m",
    "active_conditions",
    "charlson_count",
    "charlson_score",
    "active_medications",
    *OBS_FEATURES.values(),
]
BOOLEAN = ["emergent_admission"]
FEATURES = CATEGORICAL + NUMERIC + BOOLEAN
LABEL = "readmit_30d"

# Feature -> column holding the latest source timestamp it used (leakage audit, tests/test_no_leakage.py).
# "discharge_ts" marks features fixed at or before discharge by construction (demographics, stay).
FEATURE_TIMESTAMP: dict[str, str] = {
    "sex": "discharge_ts",
    "age_band": "discharge_ts",
    "los_days": "discharge_ts",
    "emergent_admission": "discharge_ts",
    "prior_encounters_12m": "prior_enc_max_ts",
    "prior_inpatient_12m": "prior_enc_max_ts",
    "ed_visits_6m": "prior_enc_max_ts",
    "active_conditions": "cond_max_ts",
    "charlson_count": "cond_max_ts",
    "charlson_score": "cond_max_ts",
    "active_medications": "med_max_ts",
    **dict.fromkeys(OBS_FEATURES.values(), "obs_max_ts"),
}
assert set(FEATURE_TIMESTAMP) == set(FEATURES), "every feature needs a leakage-audit timestamp"
