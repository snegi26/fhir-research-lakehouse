"""M3: Synthea NDJSON -> bronze (encoded resources) -> silver (SQL on FHIR views) -> gold (episodes, cohort).

No hand-written flattening: silver tables are the output of the ViewDefinitions in ``views/``, cast to
the FHIR types they declare. Gold tables are Spark SQL over silver.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from frl.config import REPO_ROOT, Settings
from frl.log import get_logger, run_id
from frl.util import sha256_file, update_manifest
from frl.views import ViewSpec, load_views

if TYPE_CHECKING:
    from pathling import PathlingContext
    from pyspark.sql import DataFrame, SparkSession

CODELISTS = REPO_ROOT / "config" / "codelists"

# FHIR primitive type -> Spark SQL type used to cast view output (Pathling returns strings).
SPARK_TYPE = {
    "dateTime": "timestamp",
    "instant": "timestamp",
    "date": "date",
    "decimal": "double",
    "integer": "int",
    "positiveInt": "int",
    "unsignedInt": "int",
    "boolean": "boolean",
}

EPISODE_GAP_HOURS = 6  # inpatient encounters starting within 6 h of the previous end form one episode
EMERGENT_WINDOW_HOURS = 24  # an EMER encounter starting up to 24 h before admission => emergent (LACE "A")

# v3 ActCode encounter class -> column suffix in the visit summary. Other classes count as "other".
VISIT_CLASSES = {
    "AMB": "ambulatory",
    "EMER": "emergency",
    "IMP": "inpatient",
    "VR": "virtual",
    "HH": "home_health",
}
ACUTE_CLASSES = ("IMP", "EMER")  # visits for which ambulatory follow-up is measured
FOLLOWUP_CLASSES = ("AMB", "VR")  # visits that count as follow-up
FOLLOWUP_WINDOWS_DAYS = (7, 30)

# Last value on or before discharge, LOINC code -> feature column.
OBS_FEATURES = {
    "8480-6": "last_systolic_bp",
    "8462-4": "last_diastolic_bp",
    "8867-4": "last_heart_rate",
    "9279-1": "last_respiratory_rate",
    "39156-5": "last_bmi",
    "29463-7": "last_body_weight",
    "718-7": "last_hemoglobin",
    "2160-0": "last_creatinine",
    "2339-0": "last_glucose",
    "4548-4": "last_hba1c",
    "2951-2": "last_sodium",
    "6298-4": "last_potassium",
}

GOLD_DESCRIPTIONS: dict[str, dict[str, str]] = {
    "encounter_episode": {
        "episode_id": "Id of the first inpatient encounter of the episode",
        "patient_id": "Reference key of the patient",
        "admit_ts": "Admission time (start of first encounter)",
        "discharge_ts": "Discharge time (latest end of the merged encounters)",
        "los_hours": "Length of stay in hours",
        "los_days": "Length of stay in whole days (floor of hours / 24)",
        "n_encounters": f"Inpatient encounters merged into the episode (gap <= {EPISODE_GAP_HOURS} h)",
        "encounter_ids": "Ids of the merged encounters",
        "admit_type_code": "SNOMED CT type of the first encounter",
        "admit_type_display": "Display of admit_type_code",
        "discharge_disposition_code": "NUBC discharge disposition of the last encounter (often absent in Synthea)",
        "died_in_hospital": "Patient death between admission and 1 day after discharge",
        "emergent_admission": f"EMER encounter started within {EMERGENT_WINDOW_HOURS} h before admission",
        "planned_admission": "admit_type_code is in config/codelists/planned_admission_snomed.csv",
    },
    "visit": {
        "visit_id": "Encounter id (silver.encounter_v.id); one row per encounter",
        "patient_id": "Reference key of the patient",
        "class_code": "v3 ActCode encounter class (AMB, EMER, IMP, VR, HH, ...)",
        "visit_category": "class_code as a label: " + ", ".join(VISIT_CLASSES.values()) + " or other",
        "type_code": "SNOMED CT type of the encounter",
        "type_display": "Display of type_code",
        "reason_code": "SNOMED CT reason for the encounter, if recorded",
        "reason_display": "Display of reason_code",
        "period_start": "Visit start",
        "period_end": "Visit end",
        "duration_minutes": "period_end - period_start in minutes (null without an end)",
        "age_at_visit": "Age in whole years at visit start",
        "practitioner_id": "Reference key of the performing Practitioner",
        "service_provider_id": "Reference key of the providing Organization",
        "n_conditions": "Conditions recorded at this encounter",
        "n_procedures": "Procedures performed at this encounter",
        "n_medication_requests": "Medication orders written at this encounter",
        "n_lab_results": "Laboratory observations recorded at this encounter",
        "n_vital_signs": "Vital-sign observations recorded at this encounter",
        "next_ambulatory_ts": "IMP and EMER visits: start of the first AMB or VR visit at or after this visit's end",
        "days_to_ambulatory_followup": "Days from visit end to next_ambulatory_ts (null: none before simulation end)",
    },
    "patient_visit_summary": {
        "patient_id": "Reference key of the patient",
        "visit_year": "Calendar year of visit start",
        "n_visits": "Visits of any class starting in the year",
        **{f"n_{label}": f"{code} visits" for code, label in VISIT_CLASSES.items()},
        "n_other": "Visits of any other class",
        "total_visit_hours": "Sum of visit durations in hours",
        "n_visits_with_diagnosis": "Visits at which at least one condition was recorded",
        **{
            f"inpatient_followup_{d}d": f"Inpatient encounters with an AMB or VR visit within {d} days of the end"
            for d in FOLLOWUP_WINDOWS_DAYS
        },
        **{
            f"emergency_followup_{d}d": f"Emergency encounters with an AMB or VR visit within {d} days of the end"
            for d in FOLLOWUP_WINDOWS_DAYS
        },
    },
}


@dataclass(frozen=True)
class TableResult:
    name: str
    rows: int
    inputs: tuple[str, ...]
    view_version: str | None = None
    view_sha256: str | None = None


def cast_view(df: DataFrame, spec: ViewSpec) -> DataFrame:
    """Cast each column to the Spark type matching the FHIR type declared in the ViewDefinition."""
    from pyspark.sql import functions as F  # noqa: N812

    exprs = []
    for col in spec.columns:
        target = SPARK_TYPE.get(col.fhir_type)
        exprs.append(F.col(col.name).cast(target).alias(col.name) if target else F.col(col.name))
    return df.select(*exprs)


def build_bronze(pc: PathlingContext, settings: Settings) -> list[TableResult]:
    from frl.spark import write_table

    ndjson_dir = settings.path("raw") / "bulk" / "fhir"
    source = pc.read.ndjson(str(ndjson_dir))
    results = []
    for rtype in sorted(source.resource_types()):
        name = f"bronze.{rtype.lower()}"
        rows = write_table(pc.spark, settings, source.read(rtype), name)
        file = ndjson_dir / f"{rtype}.ndjson"
        results.append(TableResult(name, rows, (f"{file.relative_to(REPO_ROOT)}@{sha256_file(file)[:12]}",)))
        get_logger().info("transform.bronze", table=name, rows=rows)
    return results


def build_silver(pc: PathlingContext, settings: Settings, views: list[ViewSpec]) -> list[TableResult]:
    from frl.spark import table_path, write_table

    resources = sorted({v.resource for v in views})
    frames = {
        r: pc.spark.read.format("delta").load(str(table_path(settings, f"bronze.{r.lower()}"))) for r in resources
    }
    source = pc.read.datasets(frames)
    results = []
    for spec in views:
        df = cast_view(source.view(json=spec.json_text), spec)
        name = f"silver.{spec.name}"
        rows = write_table(pc.spark, settings, df, name)
        results.append(TableResult(name, rows, (f"bronze.{spec.resource.lower()}",), spec.version, spec.sha256))
        get_logger().info("transform.silver", table=name, rows=rows, view_version=spec.version)
    return results


def _codelist(spark: SparkSession, file: str) -> DataFrame:
    with (CODELISTS / file).open() as fh:
        rows = list(csv.DictReader(fh))
    return spark.createDataFrame(rows)


def cohort_window(settings: Settings) -> tuple[str, str]:
    """(earliest admission, simulation end) for index episodes.

    Synthea exports ``exporter.years_of_history`` years before the reference date (plus some older
    encounters tied to chronic conditions). Index admissions start one year inside that window so the
    12-month look-back features are complete; discharges must leave a full follow-up window before
    the reference date (applied in SQL).
    """
    from frl.generate import synthea_property

    ref = datetime.strptime(settings.synthea.reference_date, "%Y%m%d").replace(tzinfo=UTC)
    years = int(synthea_property("exporter.years_of_history") or "10")
    start = ref.replace(year=ref.year - years + 1) if years > 0 else datetime(1900, 1, 1, tzinfo=UTC)
    fmt = "%Y-%m-%d %H:%M:%S"
    return start.strftime(fmt), ref.strftime(fmt)


EPISODE_SQL = f"""
WITH imp AS (
  SELECT id, patient_id, period_start, period_end, type_code, type_display, discharge_disposition_code
  FROM silver.encounter_v
  WHERE class_code = 'IMP' AND period_start IS NOT NULL AND period_end IS NOT NULL
), ordered AS (
  SELECT *, MAX(period_end) OVER (PARTITION BY patient_id ORDER BY period_start, id
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_end
  FROM imp
), flagged AS (
  SELECT *, CASE WHEN prev_end IS NOT NULL
                  AND period_start <= prev_end + INTERVAL {EPISODE_GAP_HOURS} HOURS THEN 0 ELSE 1 END AS new_ep
  FROM ordered
), grouped AS (
  SELECT *, SUM(new_ep) OVER (PARTITION BY patient_id ORDER BY period_start, id) AS ep_no FROM flagged
), episodes AS (
  SELECT patient_id,
         min_by(id, period_start) AS episode_id,
         MIN(period_start) AS admit_ts,
         MAX(period_end) AS discharge_ts,
         COUNT(*) AS n_encounters,
         sort_array(collect_list(id)) AS encounter_ids,
         min_by(type_code, period_start) AS admit_type_code,
         min_by(type_display, period_start) AS admit_type_display,
         max_by(discharge_disposition_code, period_end) AS discharge_disposition_code
  FROM grouped GROUP BY patient_id, ep_no
)
SELECT e.episode_id, e.patient_id, e.admit_ts, e.discharge_ts,
       ROUND((unix_timestamp(e.discharge_ts) - unix_timestamp(e.admit_ts)) / 3600.0, 2) AS los_hours,
       CAST(FLOOR((unix_timestamp(e.discharge_ts) - unix_timestamp(e.admit_ts)) / 86400) AS INT) AS los_days,
       e.n_encounters, e.encounter_ids, e.admit_type_code, e.admit_type_display, e.discharge_disposition_code,
       COALESCE(p.deceased_datetime BETWEEN e.admit_ts AND e.discharge_ts + INTERVAL 1 DAY, FALSE)
         AS died_in_hospital,
       EXISTS (SELECT 1 FROM silver.encounter_v x
               WHERE x.patient_id = e.patient_id AND x.class_code = 'EMER'
                 AND x.period_start BETWEEN e.admit_ts - INTERVAL {EMERGENT_WINDOW_HOURS} HOURS AND e.admit_ts)
         AS emergent_admission,
       e.admit_type_code IN (SELECT snomed_code FROM planned_codes) AS planned_admission
FROM episodes e JOIN silver.patient_v p ON p.id = e.patient_id
"""


def _sql_list(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _per_encounter_count(table: str, alias: str) -> str:
    return (
        f"{alias} AS (SELECT encounter_id, COUNT(DISTINCT id) AS n FROM silver.{table} "
        f"WHERE encounter_id IS NOT NULL GROUP BY encounter_id)"
    )


_VISIT_COUNTS = {
    "n_conditions": "condition_v",
    "n_procedures": "procedure_v",
    "n_medication_requests": "medication_request_v",
    "n_lab_results": "observation_labs_v",
    "n_vital_signs": "observation_vitals_v",  # distinct ids: blood pressure is one Observation, two rows
}

VISIT_SQL = f"""
WITH {", ".join(_per_encounter_count(table, f"c_{col}") for col, table in _VISIT_COUNTS.items())},
acute AS (
  SELECT id, patient_id, COALESCE(period_end, period_start) AS end_ts
  FROM silver.encounter_v
  WHERE class_code IN ({_sql_list(ACUTE_CLASSES)}) AND period_start IS NOT NULL
), followup AS (
  SELECT a.id, MIN(f.period_start) AS next_ambulatory_ts
  FROM acute a JOIN silver.encounter_v f
    ON f.patient_id = a.patient_id AND f.class_code IN ({_sql_list(FOLLOWUP_CLASSES)})
   AND f.period_start >= a.end_ts
  GROUP BY a.id
)
SELECT e.id AS visit_id, e.patient_id, e.class_code,
       CASE e.class_code {" ".join(f"WHEN '{c}' THEN '{label}'" for c, label in VISIT_CLASSES.items())}
            ELSE 'other' END AS visit_category,
       e.type_code, e.type_display, e.reason_code, e.reason_display, e.period_start, e.period_end,
       ROUND((unix_timestamp(e.period_end) - unix_timestamp(e.period_start)) / 60.0, 1) AS duration_minutes,
       CAST(FLOOR(months_between(e.period_start, p.birth_date) / 12) AS INT) AS age_at_visit,
       e.practitioner_id, e.service_provider_id,
       {", ".join(f"COALESCE(c_{col}.n, 0) AS {col}" for col in _VISIT_COUNTS)},
       f.next_ambulatory_ts,
       ROUND((unix_timestamp(f.next_ambulatory_ts) - unix_timestamp(COALESCE(e.period_end, e.period_start)))
             / 86400.0, 2) AS days_to_ambulatory_followup
FROM silver.encounter_v e
LEFT JOIN silver.patient_v p ON p.id = e.patient_id
{chr(10).join(f"LEFT JOIN c_{col} ON c_{col}.encounter_id = e.id" for col in _VISIT_COUNTS)}
LEFT JOIN followup f ON f.id = e.id
"""


def patient_visit_summary_sql(source: str) -> str:
    """Visits per patient per calendar year, by class, from a table shaped like ``gold.visit``.

    The research zone runs this over ``research.visit`` so years come from shifted dates.
    """
    by_class = ",\n       ".join(
        f"COUNT(CASE WHEN class_code = '{code}' THEN 1 END) AS n_{label}" for code, label in VISIT_CLASSES.items()
    )
    followups = ",\n       ".join(
        f"COUNT(CASE WHEN class_code = '{code}' AND days_to_ambulatory_followup <= {days} THEN 1 END)"
        f" AS {label}_followup_{days}d"
        for code, label in (("IMP", "inpatient"), ("EMER", "emergency"))
        for days in FOLLOWUP_WINDOWS_DAYS
    )
    return f"""
SELECT patient_id, YEAR(period_start) AS visit_year,
       COUNT(*) AS n_visits,
       {by_class},
       COUNT(CASE WHEN class_code IS NULL OR class_code NOT IN ({_sql_list(tuple(VISIT_CLASSES))}) THEN 1 END)
         AS n_other,
       ROUND(COALESCE(SUM(duration_minutes), 0) / 60.0, 2) AS total_visit_hours,
       COUNT(CASE WHEN n_conditions > 0 THEN 1 END) AS n_visits_with_diagnosis,
       {followups}
FROM {source}
WHERE period_start IS NOT NULL
GROUP BY patient_id, YEAR(period_start)
"""


def cohort_sql(start: str, cutoff: str, window_days: int) -> str:
    obs_pivot = ",\n       ".join(
        f"MAX(CASE WHEN code = '{code}' THEN value END) AS {name}" for code, name in OBS_FEATURES.items()
    )
    obs_codes = ", ".join(f"'{c}'" for c in OBS_FEATURES)
    return f"""
WITH idx AS (
  SELECT e.*, p.gender AS sex, p.birth_date, p.deceased_datetime,
         CAST(FLOOR(months_between(e.discharge_ts, p.birth_date) / 12) AS INT) AS age_at_discharge
  FROM gold.encounter_episode e JOIN silver.patient_v p ON p.id = e.patient_id
  WHERE NOT e.died_in_hospital
    AND e.admit_ts >= TIMESTAMP '{start}'
    AND e.discharge_ts <= TIMESTAMP '{cutoff}' - INTERVAL {window_days} DAYS
), adults AS (
  SELECT * FROM idx WHERE age_at_discharge >= 18
), readmit AS (
  SELECT i.episode_id, min_by(r.episode_id, r.admit_ts) AS readmit_episode_id, MIN(r.admit_ts) AS readmit_ts
  FROM adults i JOIN gold.encounter_episode r
    ON r.patient_id = i.patient_id AND r.admit_ts > i.discharge_ts
   AND r.admit_ts <= i.discharge_ts + INTERVAL {window_days} DAYS AND NOT r.planned_admission
  GROUP BY i.episode_id
), prior_enc AS (
  SELECT i.episode_id,
         COUNT(x.id) AS prior_encounters_12m,
         COUNT(CASE WHEN x.class_code = 'IMP' THEN 1 END) AS prior_inpatient_12m,
         COUNT(CASE WHEN x.class_code = 'EMER' AND x.period_start >= i.admit_ts - INTERVAL 182 DAYS
                    THEN 1 END) AS ed_visits_6m,
         MAX(x.period_start) AS prior_enc_max_ts
  FROM adults i LEFT JOIN silver.encounter_v x
    ON x.patient_id = i.patient_id AND x.period_start < i.admit_ts
   AND x.period_start >= i.admit_ts - INTERVAL 365 DAYS
  GROUP BY i.episode_id
), active_cond AS (
  SELECT i.episode_id, c.code, c.onset_datetime
  FROM adults i JOIN silver.condition_v c
    ON c.patient_id = i.patient_id AND c.onset_datetime <= i.discharge_ts
   AND (c.abatement_datetime IS NULL OR c.abatement_datetime > i.discharge_ts)
), cond AS (
  SELECT episode_id, COUNT(DISTINCT code) AS active_conditions, MAX(onset_datetime) AS cond_max_ts
  FROM active_cond GROUP BY episode_id
), charlson_cat AS (
  SELECT DISTINCT a.episode_id, l.category, CAST(l.weight AS INT) AS weight
  FROM active_cond a JOIN charlson_codes l ON l.snomed_code = a.code
), charlson AS (
  SELECT episode_id, COUNT(*) AS charlson_count,
         SUM(weight)
           - CASE WHEN array_contains(collect_set(category), 'diabetes_with_complications')
                   AND array_contains(collect_set(category), 'diabetes_uncomplicated') THEN 1 ELSE 0 END
           - CASE WHEN array_contains(collect_set(category), 'metastatic_solid_tumour')
                   AND array_contains(collect_set(category), 'malignancy') THEN 2 ELSE 0 END
           AS charlson_score
  FROM charlson_cat GROUP BY episode_id
), obs AS (
  SELECT patient_id, code, value_quantity AS value, effective_datetime FROM silver.observation_vitals_v
  UNION ALL
  SELECT patient_id, code, value_quantity, effective_datetime FROM silver.observation_labs_v
), last_obs AS (
  SELECT i.episode_id, o.code, max_by(o.value, o.effective_datetime) AS value,
         MAX(o.effective_datetime) AS ts
  FROM adults i JOIN obs o
    ON o.patient_id = i.patient_id AND o.effective_datetime <= i.discharge_ts
  WHERE o.code IN ({obs_codes}) AND o.value IS NOT NULL
  GROUP BY i.episode_id, o.code
), obs_wide AS (
  SELECT episode_id,
       {obs_pivot},
       MAX(ts) AS obs_max_ts
  FROM last_obs GROUP BY episode_id
), meds AS (
  SELECT i.episode_id, COUNT(DISTINCT m.code) AS active_medications, MAX(m.authored_on) AS med_max_ts
  FROM adults i JOIN silver.medication_request_v m
    ON m.patient_id = i.patient_id AND m.authored_on <= i.discharge_ts
   AND m.authored_on >= i.discharge_ts - INTERVAL 365 DAYS
  GROUP BY i.episode_id
), joined AS (
  SELECT a.episode_id, a.patient_id, a.admit_ts, a.discharge_ts, a.sex, a.age_at_discharge,
         CASE WHEN a.age_at_discharge < 40 THEN '18-39' WHEN a.age_at_discharge < 65 THEN '40-64'
              WHEN a.age_at_discharge < 80 THEN '65-79' ELSE '80+' END AS age_band,
         a.los_days, a.los_hours, a.emergent_admission, a.planned_admission, a.admit_type_code,
         COALESCE(pe.prior_encounters_12m, 0) AS prior_encounters_12m,
         COALESCE(pe.prior_inpatient_12m, 0) AS prior_inpatient_12m,
         COALESCE(pe.ed_visits_6m, 0) AS ed_visits_6m,
         COALESCE(c.active_conditions, 0) AS active_conditions,
         COALESCE(ch.charlson_count, 0) AS charlson_count,
         COALESCE(ch.charlson_score, 0) AS charlson_score,
         COALESCE(m.active_medications, 0) AS active_medications,
         {", ".join(f"o.{n}" for n in OBS_FEATURES.values())},
         pe.prior_enc_max_ts, c.cond_max_ts, o.obs_max_ts, m.med_max_ts,
         r.readmit_episode_id, r.readmit_ts,
         CASE WHEN r.episode_id IS NOT NULL THEN 1 ELSE 0 END AS readmit_30d,
         a.deceased_datetime
  FROM adults a
  LEFT JOIN prior_enc pe ON pe.episode_id = a.episode_id
  LEFT JOIN cond c ON c.episode_id = a.episode_id
  LEFT JOIN charlson ch ON ch.episode_id = a.episode_id
  LEFT JOIN obs_wide o ON o.episode_id = a.episode_id
  LEFT JOIN meds m ON m.episode_id = a.episode_id
  LEFT JOIN readmit r ON r.episode_id = a.episode_id
)
SELECT * EXCEPT (deceased_datetime),
       (CASE WHEN los_days < 1 THEN 0 WHEN los_days <= 3 THEN los_days WHEN los_days <= 6 THEN 4
             WHEN los_days <= 13 THEN 5 ELSE 7 END)
     + (CASE WHEN emergent_admission THEN 3 ELSE 0 END)
     + (CASE WHEN charlson_score >= 4 THEN 5 ELSE charlson_score END)
     + LEAST(ed_visits_6m, 4) AS lace_score
FROM joined
-- Died within the follow-up window without a readmission: outcome unobservable (competing risk).
WHERE NOT (readmit_30d = 0 AND deceased_datetime IS NOT NULL
           AND deceased_datetime <= discharge_ts + INTERVAL {window_days} DAYS)
"""


COHORT_DESCRIPTIONS = {
    "episode_id": "Index episode id (gold.encounter_episode)",
    "sex": "Administrative gender",
    "age_at_discharge": "Age in whole years at discharge",
    "age_band": "18-39, 40-64, 65-79, 80+",
    "admit_type_code": "SNOMED CT type of the admitting encounter",
    "prior_encounters_12m": "Encounters of any class starting in the 365 days before admission",
    "prior_inpatient_12m": "Inpatient encounters starting in the 365 days before admission",
    "ed_visits_6m": "Emergency encounters starting in the 182 days before admission (LACE E)",
    "active_conditions": "Distinct condition codes with onset <= discharge and not abated by discharge",
    "charlson_count": "Charlson categories present among active conditions (config/codelists/charlson_snomed.csv)",
    "charlson_score": "Weighted Charlson score with diabetes and malignancy hierarchy rules",
    "active_medications": "Distinct RxNorm codes ordered in the 365 days up to discharge (proxy, see model card)",
    **{n: f"Last value of LOINC {c} on or before discharge" for c, n in OBS_FEATURES.items()},
    "prior_enc_max_ts": "Leakage audit: latest timestamp used by encounter-count features",
    "cond_max_ts": "Leakage audit: latest onset used by condition features",
    "obs_max_ts": "Leakage audit: latest observation used by vitals/lab features",
    "med_max_ts": "Leakage audit: latest order used by the medication feature",
    "readmit_episode_id": "First unplanned inpatient episode within 30 days of discharge, if any",
    "readmit_ts": "Admission time of readmit_episode_id",
    "readmit_30d": "LABEL: 1 if an unplanned inpatient admission starts within 30 days after discharge",
    "lace_score": "LACE index (Length, Acuity, Comorbidity, ED visits), van Walraven et al. 2010",
}
GOLD_DESCRIPTIONS["readmission_cohort"] = {**GOLD_DESCRIPTIONS["encounter_episode"], **COHORT_DESCRIPTIONS}


def build_gold(spark: SparkSession, settings: Settings) -> list[TableResult]:
    from frl.spark import write_table

    _codelist(spark, "planned_admission_snomed.csv").createOrReplaceTempView("planned_codes")
    charlson = _codelist(spark, "charlson_snomed.csv")
    charlson.createOrReplaceTempView("charlson_codes")
    results = [
        TableResult(
            "gold.ref_charlson_snomed",
            write_table(spark, settings, charlson, "gold.ref_charlson_snomed"),
            ("config/codelists/charlson_snomed.csv",),
        ),
        TableResult(
            "gold.encounter_episode",
            write_table(spark, settings, spark.sql(EPISODE_SQL), "gold.encounter_episode"),
            ("silver.encounter_v", "silver.patient_v", "config/codelists/planned_admission_snomed.csv"),
        ),
        TableResult(
            "gold.visit",
            write_table(spark, settings, spark.sql(VISIT_SQL), "gold.visit"),
            ("silver.encounter_v", "silver.patient_v", *(f"silver.{t}" for t in _VISIT_COUNTS.values())),
        ),
    ]
    results.append(
        TableResult(
            "gold.patient_visit_summary",
            write_table(
                spark, settings, spark.sql(patient_visit_summary_sql("gold.visit")), "gold.patient_visit_summary"
            ),
            ("gold.visit",),
        )
    )
    start, end = cohort_window(settings)
    cohort = spark.sql(cohort_sql(start, end, settings.ml.readmission_window_days))
    results.append(
        TableResult(
            "gold.readmission_cohort",
            write_table(spark, settings, cohort, "gold.readmission_cohort"),
            (
                "gold.encounter_episode",
                "silver.patient_v",
                "silver.encounter_v",
                "silver.condition_v",
                "silver.observation_vitals_v",
                "silver.observation_labs_v",
                "silver.medication_request_v",
                "config/codelists/charlson_snomed.csv",
            ),
        )
    )
    for r in results:
        get_logger().info("transform.gold", table=r.name, rows=r.rows)
    return results


def write_lineage(spark: SparkSession, settings: Settings, step: str, results: list[TableResult]) -> None:
    """Append one row per output table to ``gold._lineage``."""
    from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

    from frl.spark import register_tables, table_path

    schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("step", StringType(), False),
            StructField("recorded_at", StringType(), False),
            StructField("output_table", StringType(), False),
            StructField("row_count", LongType(), False),
            StructField("inputs", ArrayType(StringType()), False),
            StructField("view_version", StringType(), True),
            StructField("view_sha256", StringType(), True),
        ]
    )
    now = datetime.now(UTC).isoformat()
    rows = [(run_id(), step, now, r.name, r.rows, list(r.inputs), r.view_version, r.view_sha256) for r in results]
    df = spark.createDataFrame(rows, schema)
    df.write.format("delta").mode("append").save(str(table_path(settings, "gold._lineage")))
    register_tables(spark, settings)


def run_transform(settings: Settings) -> bool:
    from frl.dq import run_dq
    from frl.governance.data_dictionary import write_data_dictionary
    from frl.spark import pathling_context

    log = get_logger()
    pc = pathling_context(settings)
    views = load_views()
    results = build_bronze(pc, settings)
    results += build_silver(pc, settings, views)
    results += build_gold(pc.spark, settings)
    write_lineage(pc.spark, settings, "transform", results)
    dq_ok, dq_summary = run_dq(pc.spark, settings)
    write_data_dictionary(pc.spark, views, GOLD_DESCRIPTIONS)
    summary: dict[str, Any] = {r.name: r.rows for r in results}
    update_manifest("transform", {"tables": summary, "dq": dq_summary})
    pc.spark.stop()
    log.info("transform.complete", tables=len(results), dq_passed=dq_ok)
    return dq_ok
