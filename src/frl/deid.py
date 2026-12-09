"""M4: de-identify the silver/gold layers into the ``research`` zone.

Rules (``docs/GOVERNANCE.md``, ADR 0005). Changing them requires sign-off (spec section 8).

* Direct identifiers dropped: names, street address, city, full postal code, telecom, MRN, SSN/SIN,
  driver's licence, passport. Geography is reduced to a region code derived from the postal code's
  first letter (Ontario FSA region) or the state for the US fallback.
* Patient ids and every resource id are replaced by keyed pseudonyms: HMAC-SHA256(key, "<type>:<id>").
  Synthea resource ids embed the patient UUID prefix, so all ids are re-keyed, not only Patient ids.
* Dates are shifted per patient by a fixed offset in [-N, +N] days (N = ``deid.date_shift_max_days``),
  derived from the key; the offsets live only in ``restricted.patient_map``.
* Ages above 89 are top-coded to 90; birth dates are not released.
* k-anonymity on (age_band, sex, region): cells in equivalence classes smaller than k are suppressed
  (region first, then age_band, then sex); rows still in a class smaller than k are removed.
"""

from __future__ import annotations

import getpass
import hashlib
import hmac
import json
import os
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd  # module level: pandas_udf resolves the UDF's type hints from module globals

from frl.config import Settings
from frl.log import get_logger, run_id
from frl.util import update_manifest, write_json

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

SUPPRESSED = "*"
ONTARIO_REGIONS = {
    "K": "ON-EAST",
    "L": "ON-CENTRAL",
    "M": "ON-TORONTO",
    "N": "ON-SOUTHWEST",
    "P": "ON-NORTH",
}

# Columns that are dropped wholesale (direct identifiers or not needed for research).
DIRECT_IDENTIFIERS = (
    "family_name",
    "given_name",
    "address_line",
    "city",
    "postal_code",
    "phone",
    "mrn",
    "ssn",
    "drivers_licence",
    "passport",
)

# Silver table -> (id columns to pseudonymize, timestamp/date columns to shift, columns dropped).
CLINICAL = {
    "encounter_v": (("id", "patient_id"), ("period_start", "period_end"), ("service_provider_id", "practitioner_id")),
    "condition_v": (
        ("id", "patient_id", "encounter_id"),
        ("onset_datetime", "abatement_datetime", "recorded_date"),
        (),
    ),
    "observation_labs_v": (("id", "patient_id", "encounter_id"), ("effective_datetime",), ()),
    "observation_vitals_v": (("id", "patient_id", "encounter_id"), ("effective_datetime",), ()),
    "medication_request_v": (
        ("id", "patient_id", "encounter_id", "reason_condition_id"),
        ("authored_on",),
        (),
    ),
    "procedure_v": (("id", "patient_id", "encounter_id"), ("performed_start", "performed_end"), ()),
}
COHORT_IDS = ("episode_id", "patient_id", "readmit_episode_id")
COHORT_TIMES = (
    "admit_ts",
    "discharge_ts",
    "readmit_ts",
    "prior_enc_max_ts",
    "cond_max_ts",
    "obs_max_ts",
    "med_max_ts",
)
COHORT_DROP = ("age_at_discharge",)
VISIT_IDS = ("visit_id", "patient_id")
VISIT_TIMES = ("period_start", "period_end", "next_ambulatory_ts")
VISIT_DROP = ("practitioner_id", "service_provider_id")

RESEARCH_DESCRIPTIONS: dict[str, dict[str, str]] = {
    "patient": {
        "patient_id": "Keyed pseudonym (HMAC-SHA256) of the patient id",
        "sex": "Administrative gender (suppressed to '*' where k < threshold)",
        "age_years": "Age at reference date or death, top-coded at 90",
        "age_band": "0-17, 18-39, 40-64, 65-79, 80+ (suppressed to '*' where k < threshold)",
        "region": "Region code from postal code first letter (suppressed to '*' where k < threshold)",
        "deceased": "Patient has died",
        "deceased_date": "Date of death, shifted per patient",
        "k_class_size": "Size of the patient's (age_band, sex, region) equivalence class after suppression",
    },
    "readmission_cohort": {
        "episode_id": "Keyed pseudonym of the index episode",
        "patient_id": "Keyed pseudonym of the patient",
        "admit_ts": "Admission time, shifted per patient",
        "discharge_ts": "Discharge time, shifted per patient",
        "age_years": "Age at discharge, top-coded at 90",
        "readmit_30d": "LABEL: unplanned inpatient admission within 30 days of discharge",
        "lace_score": "LACE index",
    },
    "visit": {
        "visit_id": "Keyed pseudonym of the encounter",
        "patient_id": "Keyed pseudonym of the patient",
        "period_start": "Visit start, shifted per patient",
        "period_end": "Visit end, shifted per patient",
        "age_at_visit": "Age in whole years at visit start, top-coded at 90",
        "next_ambulatory_ts": "Start of the follow-up AMB or VR visit, shifted per patient",
    },
    "patient_visit_summary": {
        "patient_id": "Keyed pseudonym of the patient",
        "visit_year": "Calendar year of the shifted visit start (recomputed from research.visit)",
    },
}


RESEARCH_PATIENT_SCHEMA = (
    "patient_id string, sex string, age_years int, age_band string, region string, deceased boolean, "
    "deceased_date date, k_class_size int"
)


class DeidError(RuntimeError):
    """Raised when de-identification cannot run safely (for example, no key)."""


@dataclass(frozen=True)
class KReport:
    k_before: int
    k_after: int
    classes_before: int
    classes_after: int
    cells_suppressed: dict[str, int]
    rows_removed: int
    threshold: int


def load_key(settings: Settings) -> bytes:
    """Pseudonymization key from ``$FRL_PSEUDONYM_KEY`` (hex).

    For a local demo without a key, one is generated into ``data/state/pseudonym.key`` (mode 600,
    gitignored) so ``make all`` works from a clean clone; GOVERNANCE.md covers rotation.
    """
    raw = os.environ.get(settings.deid.hmac_key_env, "").strip()
    key_file = settings.path("state") / "pseudonym.key"
    if not raw and key_file.exists():
        raw = key_file.read_text().strip()
    if not raw:
        raw = secrets.token_hex(32)
        key_file.parent.mkdir(parents=True, exist_ok=True)
        key_file.write_text(raw + "\n")
        key_file.chmod(0o600)
        get_logger().warning("deid.generated_local_key", path=str(key_file))
    try:
        key = bytes.fromhex(raw)
    except ValueError as exc:
        raise DeidError(f"{settings.deid.hmac_key_env} must be hex") from exc
    if len(key) < 32:
        raise DeidError(f"{settings.deid.hmac_key_env} must be at least 32 bytes (64 hex chars)")
    return key


def pseudonym(key: bytes, namespace: str, value: str) -> str:
    """Keyed pseudonym: first 32 hex chars of HMAC-SHA256(key, "<namespace>:<value>")."""
    return hmac.new(key, f"{namespace}:{value}".encode(), hashlib.sha256).hexdigest()[:32]


def date_shift_days(key: bytes, patient_id: str, max_days: int) -> int:
    """Fixed per-patient offset in [-max_days, max_days], never 0."""
    digest = hmac.new(key, f"dateshift:{patient_id}".encode(), hashlib.sha256).digest()
    offset = int.from_bytes(digest[:8], "big") % (2 * max_days) - max_days
    return offset if offset < 0 else offset + 1


def region_of(postal_code: str | None, province: str | None, country: str | None) -> str:
    if country == "CA" and postal_code:
        return ONTARIO_REGIONS.get(postal_code[:1].upper(), "CA-OTHER")
    return (province or "UNKNOWN").upper().replace(" ", "-")


def age_band(age: int) -> str:
    if age < 18:
        return "0-17"
    if age < 40:
        return "18-39"
    if age < 65:
        return "40-64"
    if age < 80:
        return "65-79"
    return "80+"


# Order in which quasi-identifiers are suppressed in small classes: least analytic value first.
SUPPRESSION_ORDER = ("region", "age_band", "sex")


def k_anonymize(rows: list[dict[str, Any]], qis: list[str], k: int) -> tuple[list[dict[str, Any]], KReport]:
    """Local suppression: in classes smaller than k, blank one QI at a time in ``SUPPRESSION_ORDER``
    (QIs not listed there go last); rows still in a class smaller than k are removed.
    """
    from collections import Counter

    def classes(data: list[dict[str, Any]]) -> Counter[tuple[Any, ...]]:
        return Counter(tuple(r[q] for q in qis) for r in data)

    before = classes(rows)
    suppressed: dict[str, int] = {}
    out = [dict(r) for r in rows]
    order = [q for q in SUPPRESSION_ORDER if q in qis] + [q for q in qis if q not in SUPPRESSION_ORDER]
    for qi in order:
        counts = classes(out)
        n = 0
        for r in out:
            if counts[tuple(r[q] for q in qis)] < k and r[qi] != SUPPRESSED:
                r[qi] = SUPPRESSED
                n += 1
        suppressed[qi] = n
    counts = classes(out)
    kept = [r for r in out if counts[tuple(r[q] for q in qis)] >= k]
    after = classes(kept)
    for r in kept:
        r["k_class_size"] = after[tuple(r[q] for q in qis)]
    report = KReport(
        k_before=min(before.values()) if before else 0,
        k_after=min(after.values()) if after else 0,
        classes_before=len(before),
        classes_after=len(after),
        cells_suppressed=suppressed,
        rows_removed=len(out) - len(kept),
        threshold=k,
    )
    return kept, report


def _shift(col: Column, days: Column) -> Column:
    from pyspark.sql import functions as F  # noqa: N812

    return col + F.make_dt_interval(days)


def _pseudo_udf(key: bytes, namespace: str) -> Any:
    from pyspark.sql.pandas.functions import pandas_udf

    def _pseudonymize(values: pd.Series) -> pd.Series:
        return values.map(lambda v: None if v is None else pseudonym(key, namespace, v))

    # Vectorized UDF. PySpark's overloads do not accept a plain pd.Series signature under mypy --strict.
    return pandas_udf(_pseudonymize, "string")  # type: ignore[call-overload]


def build_patient_map(spark: SparkSession, settings: Settings, key: bytes) -> list[dict[str, Any]]:
    """Restricted mapping table: patient id -> pseudonym, date shift, quasi-identifiers."""
    ref = datetime.strptime(settings.synthea.reference_date, "%Y%m%d").date()
    rows = []
    for p in spark.table("silver.patient_v").collect():
        end = p["deceased_datetime"].date() if p["deceased_datetime"] else ref
        bd = p["birth_date"]
        age = end.year - bd.year - ((end.month, end.day) < (bd.month, bd.day))
        rows.append(
            {
                "patient_id": p["id"],
                "pseudo_id": pseudonym(key, "Patient", p["id"]),
                "date_shift_days": date_shift_days(key, p["id"], settings.deid.date_shift_max_days),
                "age_years": min(age, settings.deid.top_code_age + 1),
                "age_band": age_band(age),
                "sex": p["gender"] or "unknown",
                "region": region_of(p["postal_code"], p["province"], p["country"]),
                "deceased": p["deceased_datetime"] is not None,
                "deceased_datetime": p["deceased_datetime"],
            }
        )
    return rows


def deidentify_table(
    df: DataFrame,
    shift: DataFrame,
    key: bytes,
    ids: tuple[str, ...],
    times: tuple[str, ...],
    drop: tuple[str, ...],
    id_namespaces: dict[str, str],
) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: N812

    df = df.join(shift, df["patient_id"] == shift["_pid"], "inner")
    for col in times:
        df = df.withColumn(col, _shift(F.col(col), F.col("_shift")))
    for col in ids:
        df = df.withColumn(col, _pseudo_udf(key, id_namespaces.get(col, col))(F.col(col)))
    return df.drop("_pid", "_shift", *drop)


def write_audit(settings: Settings, entries: list[dict[str, Any]]) -> Path:
    """Append-only extract audit log (one JSON line per table extracted)."""
    path = settings.path("lakehouse") / "restricted" / "audit" / "extract_audit.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as fh:
        for entry in entries:
            fh.write(json.dumps(entry, sort_keys=True, default=str) + "\n")
    return path


def run_deid(settings: Settings) -> bool:
    from pyspark.sql import functions as F  # noqa: N812

    from frl.governance.data_dictionary import write_data_dictionary
    from frl.spark import pathling_context, write_table
    from frl.transform import GOLD_DESCRIPTIONS, patient_visit_summary_sql
    from frl.views import load_views

    log = get_logger()
    key = load_key(settings)
    pc = pathling_context(settings)
    spark = pc.spark

    patient_map = build_patient_map(spark, settings, key)
    map_df = spark.createDataFrame(patient_map)
    write_table(spark, settings, map_df, "restricted.patient_map")

    qis = list(settings.deid.quasi_identifiers)
    research_patients, k_report = k_anonymize(
        [
            {
                q: r[q]
                for q in (
                    "pseudo_id",
                    "age_years",
                    "age_band",
                    "sex",
                    "region",
                    "deceased",
                    "deceased_datetime",
                    "date_shift_days",
                )
            }
            for r in patient_map
        ],
        qis,
        settings.deid.k_threshold,
    )
    released = {r["pseudo_id"] for r in research_patients}
    patient_df = spark.createDataFrame(
        [
            {
                "patient_id": r["pseudo_id"],
                "sex": r["sex"],
                "age_years": r["age_years"],
                "age_band": r["age_band"],
                "region": r["region"],
                "deceased": r["deceased"],
                "deceased_date": (r["deceased_datetime"].date() + timedelta(days=r["date_shift_days"]))
                if r["deceased_datetime"]
                else None,
                "k_class_size": r["k_class_size"],
            }
            for r in research_patients
        ],
        schema=RESEARCH_PATIENT_SCHEMA,
    )

    shift = map_df.where(F.col("pseudo_id").isin(list(released))).select(
        F.col("patient_id").alias("_pid"), F.col("date_shift_days").alias("_shift")
    )
    namespaces = {
        "patient_id": "Patient",
        "encounter_id": "Encounter",
        "episode_id": "Encounter",
        "readmit_episode_id": "Encounter",
        "visit_id": "Encounter",
        "reason_condition_id": "Condition",
    }
    counts: dict[str, int] = {}
    audit: list[dict[str, Any]] = []
    actor = os.environ.get("FRL_ACTOR") or getpass.getuser()
    now = datetime.now(UTC).isoformat()

    def release(df: DataFrame, name: str, source: str) -> None:
        rows = write_table(spark, settings, df, f"research.{name}")
        counts[f"research.{name}"] = rows
        audit.append(
            {
                "run_id": run_id(),
                "at": now,
                "actor": actor,
                "purpose": "research extract (M4)",
                "source": source,
                "target": f"research.{name}",
                "columns": df.columns,
                "row_count": rows,
            }
        )

    release(patient_df, "patient", "silver.patient_v")
    for table, (ids, times, drop) in CLINICAL.items():
        resource = table.removesuffix("_v").split("_")[0].capitalize()
        ns = {**namespaces, "id": {"Medication": "MedicationRequest"}.get(resource, resource)}
        df = deidentify_table(spark.table(f"silver.{table}"), shift, key, ids, times, drop, ns)
        release(df, table.removesuffix("_v"), f"silver.{table}")

    gold_cohort = spark.table("gold.readmission_cohort").withColumn(
        "age_years", F.least(F.col("age_at_discharge"), F.lit(settings.deid.top_code_age + 1))
    )
    cohort = deidentify_table(gold_cohort, shift, key, COHORT_IDS, COHORT_TIMES, COHORT_DROP, namespaces)
    release(cohort, "readmission_cohort", "gold.readmission_cohort")

    gold_visit = spark.table("gold.visit").withColumn(
        "age_at_visit", F.least(F.col("age_at_visit"), F.lit(settings.deid.top_code_age + 1))
    )
    release(
        deidentify_table(gold_visit, shift, key, VISIT_IDS, VISIT_TIMES, VISIT_DROP, namespaces),
        "visit",
        "gold.visit",
    )
    # Recomputed from shifted dates, not copied from gold: gold's calendar years would undo the date shift.
    release(spark.sql(patient_visit_summary_sql("research.visit")), "patient_visit_summary", "research.visit")

    audit_path = write_audit(settings, audit)
    k_payload = {
        "run_id": run_id(),
        "quasi_identifiers": qis,
        **k_report.__dict__,
        "patients_in": len(patient_map),
        "patients_released": len(research_patients),
    }
    write_json(settings.path("reports") / "deid_k_report.json", k_payload)
    descriptions = {**RESEARCH_DESCRIPTIONS}
    for name in ("readmission_cohort", "visit", "patient_visit_summary"):
        descriptions[name] = {**GOLD_DESCRIPTIONS[name], **RESEARCH_DESCRIPTIONS[name]}
    write_data_dictionary(spark, load_views(), GOLD_DESCRIPTIONS, descriptions)
    update_manifest("deid", {"tables": counts, "k": k_payload, "audit_log": str(audit_path)})
    spark.stop()
    ok = k_report.k_after >= settings.deid.k_threshold
    log.info("deid.complete", k_after=k_report.k_after, released=len(research_patients), ok=ok)
    return ok
