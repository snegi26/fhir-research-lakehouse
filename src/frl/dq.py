"""M3 data quality: row counts, null rates, referential integrity, code-system validity.

Each rule is a SQL query returning one number (``value``) checked against a threshold. Rules marked
``blocking`` fail ``make transform``; the rest are warnings. Output: ``reports/dq_report.json``.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from frl.config import Settings
from frl.log import get_logger, run_id
from frl.transform import VISIT_CLASSES
from frl.util import read_manifest, write_json

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SNOMED = "http://snomed.info/sct"
LOINC = "http://loinc.org"
RXNORM = "http://www.nlm.nih.gov/research/umls/rxnorm"
CDT = "http://www.ada.org/cdt"  # ADA dental procedure codes, used by Synthea's dental module
CODE_PATTERN = {
    SNOMED: r"^[0-9]{6,18}$",
    LOINC: r"^[0-9]{1,7}-[0-9]$",
    RXNORM: r"^[0-9]{1,9}$",
    CDT: r"^D[0-9]{4}$",
}

CLINICAL_TABLES = (
    "encounter_v",
    "condition_v",
    "observation_labs_v",
    "observation_vitals_v",
    "medication_request_v",
    "procedure_v",
)
CODED_TABLES: dict[str, tuple[str, ...]] = {
    "condition_v": (SNOMED,),
    "observation_labs_v": (LOINC,),
    "observation_vitals_v": (LOINC,),
    "medication_request_v": (RXNORM,),
    "procedure_v": (SNOMED, CDT),
}
REQUIRED_FIELDS = {
    "patient_v": ("id", "gender", "birth_date"),
    "encounter_v": ("id", "patient_id", "class_code", "period_start"),
    "condition_v": ("id", "patient_id", "code", "onset_datetime"),
    "observation_labs_v": ("id", "patient_id", "code", "effective_datetime"),
    "observation_vitals_v": ("id", "patient_id", "code", "effective_datetime"),
    "medication_request_v": ("id", "patient_id", "code", "authored_on"),
    "procedure_v": ("id", "patient_id", "code", "performed_start"),
}


@dataclass(frozen=True)
class Rule:
    name: str
    table: str
    category: str
    sql: str
    op: str  # "==", "<=", ">="
    threshold: float
    blocking: bool
    description: str


@dataclass(frozen=True)
class RuleResult:
    name: str
    table: str
    category: str
    value: float
    op: str
    threshold: float
    blocking: bool
    passed: bool
    description: str


def build_rules(expected_patients: int | None) -> list[Rule]:
    rules: list[Rule] = []
    for table in ("patient_v", *CLINICAL_TABLES):
        rules.append(
            Rule(
                f"{table}.row_count",
                f"silver.{table}",
                "row_count",
                f"SELECT COUNT(*) FROM silver.{table}",
                ">=",
                1,
                True,
                "Table is not empty",
            )
        )
    if expected_patients is not None:
        rules.append(
            Rule(
                "patient_v.matches_manifest",
                "silver.patient_v",
                "row_count",
                "SELECT COUNT(*) FROM silver.patient_v",
                "==",
                expected_patients,
                True,
                "Patient rows equal the Synthea record count in data/manifest.json",
            )
        )
    for table, cols in REQUIRED_FIELDS.items():
        for col in cols:
            rules.append(
                Rule(
                    f"{table}.{col}.null_rate",
                    f"silver.{table}",
                    "null_rate",
                    f"SELECT COALESCE(AVG(CASE WHEN {col} IS NULL THEN 1.0 ELSE 0.0 END), 0) FROM silver.{table}",
                    "<=",
                    0.0,
                    True,
                    f"Required field {col} is never null",
                )
            )
    rules.append(
        Rule(
            "encounter_v.period_end.null_rate",
            "silver.encounter_v",
            "null_rate",
            "SELECT COALESCE(AVG(CASE WHEN period_end IS NULL THEN 1.0 ELSE 0.0 END), 0) FROM silver.encounter_v",
            "<=",
            0.01,
            False,
            "Encounters mostly have an end time",
        )
    )
    rules.append(
        Rule(
            "patient_v.id.unique",
            "silver.patient_v",
            "uniqueness",
            "SELECT COUNT(*) - COUNT(DISTINCT id) FROM silver.patient_v",
            "==",
            0,
            True,
            "Patient ids are unique",
        )
    )
    for table in CLINICAL_TABLES:
        key = "id, code" if table == "observation_vitals_v" else "id"
        rules.append(
            Rule(
                f"{table}.key.unique",
                f"silver.{table}",
                "uniqueness",
                f"SELECT COUNT(*) - COUNT(DISTINCT {key}) FROM silver.{table}",
                "==",
                0,
                True,
                f"({key}) is unique",
            )
        )
        rules.append(
            Rule(
                f"{table}.patient_fk",
                f"silver.{table}",
                "referential_integrity",
                f"SELECT COUNT(*) FROM silver.{table} t LEFT ANTI JOIN silver.patient_v p ON p.id = t.patient_id",
                "==",
                0,
                True,
                "Every subject exists in patient_v",
            )
        )
        if table != "encounter_v":
            rules.append(
                Rule(
                    f"{table}.encounter_fk",
                    f"silver.{table}",
                    "referential_integrity",
                    f"SELECT COUNT(*) FROM silver.{table} t LEFT ANTI JOIN silver.encounter_v e "
                    f"ON e.id = t.encounter_id WHERE t.encounter_id IS NOT NULL",
                    "==",
                    0,
                    False,
                    "Every encounter reference exists in encounter_v",
                )
            )
    for table, systems in CODED_TABLES.items():
        allowed = ", ".join(f"'{x}'" for x in systems)
        syntax = " OR ".join(f"(system = '{x}' AND code RLIKE '{CODE_PATTERN[x]}')" for x in systems)
        rules.append(
            Rule(
                f"{table}.code_system",
                f"silver.{table}",
                "code_system",
                f"SELECT COUNT(*) FROM silver.{table} WHERE system IS NULL OR system NOT IN ({allowed})",
                "==",
                0,
                True,
                f"Every row is coded in {' or '.join(systems)}",
            )
        )
        rules.append(
            Rule(
                f"{table}.code_format",
                f"silver.{table}",
                "code_system",
                f"SELECT COUNT(*) FROM silver.{table} WHERE NOT ({syntax})",
                "==",
                0,
                True,
                "Codes match their code system's syntax",
            )
        )
    rules.append(
        Rule(
            "encounter_v.type_system",
            "silver.encounter_v",
            "code_system",
            f"SELECT COUNT(*) FROM silver.encounter_v WHERE type_system <> '{SNOMED}'",
            "==",
            0,
            True,
            "Encounter types are SNOMED CT",
        )
    )
    rules.append(
        Rule(
            "encounter_v.practitioner_id.null_rate",
            "silver.encounter_v",
            "null_rate",
            "SELECT COALESCE(AVG(CASE WHEN practitioner_id IS NULL THEN 1.0 ELSE 0.0 END), 0) FROM silver.encounter_v",
            "<=",
            0.01,
            False,
            "Encounters mostly name a performing practitioner",
        )
    )
    rules += [
        Rule(
            "visit.matches_encounters",
            "gold.visit",
            "row_count",
            "SELECT (SELECT COUNT(*) FROM gold.visit) - (SELECT COUNT(*) FROM silver.encounter_v)",
            "==",
            0,
            True,
            "One visit row per encounter",
        ),
        Rule(
            "visit.duration_non_negative",
            "gold.visit",
            "plausibility",
            "SELECT COUNT(*) FROM gold.visit WHERE duration_minutes < 0",
            "==",
            0,
            True,
            "Visit end is not before visit start",
        ),
        Rule(
            "visit.followup_after_visit",
            "gold.visit",
            "plausibility",
            "SELECT COUNT(*) FROM gold.visit WHERE days_to_ambulatory_followup < 0",
            "==",
            0,
            True,
            "Follow-up visits start at or after the end of the visit they follow",
        ),
        Rule(
            "patient_visit_summary.reconciles_with_visit",
            "gold.patient_visit_summary",
            "reconciliation",
            "SELECT (SELECT COALESCE(SUM(n_visits), 0) FROM gold.patient_visit_summary)"
            " - (SELECT COUNT(*) FROM gold.visit WHERE period_start IS NOT NULL)",
            "==",
            0,
            True,
            "Summary visit counts add up to gold.visit",
        ),
        Rule(
            "patient_visit_summary.class_counts_add_up",
            "gold.patient_visit_summary",
            "reconciliation",
            "SELECT COUNT(*) FROM gold.patient_visit_summary WHERE n_visits <> "
            + " + ".join(f"n_{label}" for label in (*VISIT_CLASSES.values(), "other")),
            "==",
            0,
            True,
            "Per-class counts add up to n_visits",
        ),
    ]
    rules += [
        Rule(
            "encounter_episode.los_non_negative",
            "gold.encounter_episode",
            "plausibility",
            "SELECT COUNT(*) FROM gold.encounter_episode WHERE los_hours < 0",
            "==",
            0,
            True,
            "Discharge is not before admission",
        ),
        Rule(
            "readmission_cohort.label_binary",
            "gold.readmission_cohort",
            "plausibility",
            "SELECT COUNT(*) FROM gold.readmission_cohort WHERE readmit_30d NOT IN (0, 1)",
            "==",
            0,
            True,
            "Label is 0 or 1",
        ),
        Rule(
            "readmission_cohort.row_count",
            "gold.readmission_cohort",
            "row_count",
            "SELECT COUNT(*) FROM gold.readmission_cohort",
            ">=",
            1,
            True,
            "Cohort is not empty",
        ),
        Rule(
            "readmission_cohort.no_feature_after_discharge",
            "gold.readmission_cohort",
            "leakage",
            "SELECT COUNT(*) FROM gold.readmission_cohort WHERE prior_enc_max_ts > discharge_ts "
            "OR cond_max_ts > discharge_ts OR obs_max_ts > discharge_ts OR med_max_ts > discharge_ts",
            "==",
            0,
            True,
            "No feature uses data timestamped after discharge",
        ),
    ]
    return rules


def _passes(value: float, op: str, threshold: float) -> bool:
    if op == "==":
        return value == threshold
    if op == "<=":
        return value <= threshold
    if op == ">=":
        return value >= threshold
    raise ValueError(op)


def run_dq(spark: SparkSession, settings: Settings) -> tuple[bool, dict[str, Any]]:
    log = get_logger()
    records = read_manifest().get("generation", {}).get("records", {})
    expected = records.get("total")
    results: list[RuleResult] = []
    for rule in build_rules(int(expected) if expected is not None else None):
        value = float(spark.sql(rule.sql).collect()[0][0] or 0)
        passed = _passes(value, rule.op, rule.threshold)
        results.append(
            RuleResult(
                rule.name,
                rule.table,
                rule.category,
                value,
                rule.op,
                rule.threshold,
                rule.blocking,
                passed,
                rule.description,
            )
        )
        if not passed:
            log.warning("dq.rule_failed", rule=rule.name, value=value, blocking=rule.blocking)
    blocking_failures = [r.name for r in results if r.blocking and not r.passed]
    summary = {
        "rules": len(results),
        "passed": sum(r.passed for r in results),
        "blocking_failures": blocking_failures,
        "warnings": [r.name for r in results if not r.blocking and not r.passed],
    }
    write_json(
        settings.path("reports") / "dq_report.json",
        {
            "run_id": run_id(),
            "generated_at": datetime.now(UTC).isoformat(),
            "summary": summary,
            "results": [asdict(r) for r in results],
        },
    )
    log.info("dq.complete", **summary)
    return not blocking_failures, summary
