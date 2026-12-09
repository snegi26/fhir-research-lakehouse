"""M5: research-zone subset -> FHIR R4 JSON -> FHIR RDF (Turtle, HAPI RDF parser) -> SPARQL (Oxigraph).

Why the library CLI rather than the server's ``_format=ttl`` (ADR 0006): the subset comes from the
de-identified research zone, and the HAPI server holds identifiable data, so research resources are not
written back to it. The server's Turtle output is still exercised by ``tests/test_interop.py``.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from frl.config import REPO_ROOT, Settings
from frl.log import get_logger, run_id
from frl.util import update_manifest, write_json

if TYPE_CHECKING:
    import pandas as pd
    import pyoxigraph

RDF_JAR = REPO_ROOT / "src" / "frl" / "rdf_export" / "target" / "fhir-rdf-export.jar"
SPARQL_DIR = REPO_ROOT / "src" / "frl" / "sparql"
BASE_URL = "https://frl.example.org/fhir"
HTEST_TAG = {
    "system": "http://terminology.hl7.org/CodeSystem/v3-ActReason",
    "code": "HTEST",
    "display": "test health data",
}
SNOMED = "http://snomed.info/sct"
UCUM = "http://unitsofmeasure.org"
BP_PANEL = "85354-9"
BP_COMPONENTS = {"8480-6", "8462-4"}
DIABETES_T2 = "44054006"


def _ts(value: Any) -> str | None:
    """FHIR dateTime (UTC offset) or date string; None for null/NaT."""
    import pandas as pd

    if value is None or pd.isna(value):
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _present(value: Any) -> bool:
    return value is not None and value == value  # filters None and NaN


def _coding(system: Any, code: Any, display: Any = None) -> dict[str, Any]:
    coding: dict[str, Any] = {"system": system, "code": code}
    if _present(display):
        coding["display"] = display
    return coding


def _ref(kind: str, value: Any) -> dict[str, str]:
    return {"reference": f"{kind}/{value}"}


def _clean(resource: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in resource.items() if v is not None and v != [] and v != {}}


def select_patients(tables: dict[str, pd.DataFrame], n: int) -> list[str]:
    """Deterministic subset: patients with type 2 diabetes first, then cohort patients, then by pseudonym."""
    patients = tables["patient"]["patient_id"]
    diabetic = set(tables["condition"].loc[tables["condition"]["code"] == DIABETES_T2, "patient_id"])
    cohort = set(tables["readmission_cohort"]["patient_id"])
    ranked = sorted(patients, key=lambda p: (p not in diabetic, p not in cohort, p))
    return ranked[:n]


def build_bundles(tables: dict[str, pd.DataFrame], patient_ids: list[str]) -> dict[str, dict[str, Any]]:
    """One FHIR collection bundle per patient, from research-zone rows only."""
    entries: dict[str, list[dict[str, Any]]] = defaultdict(list)
    wanted = set(patient_ids)
    meta = {"tag": [HTEST_TAG]}

    for r in tables["patient"].itertuples():
        if r.patient_id not in wanted:
            continue
        entries[r.patient_id].append(
            _clean(
                {
                    "resourceType": "Patient",
                    "id": r.patient_id,
                    "meta": meta,
                    "gender": r.sex if r.sex in {"male", "female", "other", "unknown"} else None,
                    "deceasedDateTime": _ts(r.deceased_date) if r.deceased else None,
                    "address": [{"district": r.region, "country": "CA"}] if r.region != "*" else None,
                }
            )
        )
    for r in tables["encounter"].itertuples():
        if r.patient_id not in wanted:
            continue
        entries[r.patient_id].append(
            _clean(
                {
                    "resourceType": "Encounter",
                    "id": r.id,
                    "meta": meta,
                    "status": r.status,
                    "class": _coding("http://terminology.hl7.org/CodeSystem/v3-ActCode", r.class_code),
                    "type": [{"coding": [_coding(r.type_system, r.type_code, r.type_display)]}],
                    "subject": _ref("Patient", r.patient_id),
                    "period": _clean({"start": _ts(r.period_start), "end": _ts(r.period_end)}),
                    "reasonCode": [{"coding": [_coding(r.reason_system, r.reason_code, r.reason_display)]}]
                    if _present(r.reason_code)
                    else None,
                }
            )
        )
    for r in tables["condition"].itertuples():
        if r.patient_id not in wanted:
            continue
        entries[r.patient_id].append(
            _clean(
                {
                    "resourceType": "Condition",
                    "id": r.id,
                    "meta": meta,
                    "clinicalStatus": {
                        "coding": [
                            _coding("http://terminology.hl7.org/CodeSystem/condition-clinical", r.clinical_status)
                        ]
                    }
                    if _present(r.clinical_status)
                    else None,
                    "code": {"coding": [_coding(r.system, r.code, r.display)]},
                    "subject": _ref("Patient", r.patient_id),
                    "encounter": _ref("Encounter", r.encounter_id) if _present(r.encounter_id) else None,
                    "onsetDateTime": _ts(r.onset_datetime),
                    "abatementDateTime": _ts(r.abatement_datetime),
                }
            )
        )
    for r in tables["observation_labs"].itertuples():
        if r.patient_id not in wanted:
            continue
        value: dict[str, Any] = {}
        if _present(r.value_quantity):
            value["valueQuantity"] = _clean(
                {"value": float(r.value_quantity), "unit": r.value_unit, "system": UCUM, "code": r.value_unit}
            )
        elif _present(r.value_code):
            value["valueCodeableConcept"] = {"coding": [_coding(SNOMED, r.value_code)]}
        entries[r.patient_id].append(
            _clean(
                {
                    "resourceType": "Observation",
                    "id": r.id,
                    "meta": meta,
                    "status": "final",
                    "category": [
                        {
                            "coding": [
                                _coding("http://terminology.hl7.org/CodeSystem/observation-category", "laboratory")
                            ]
                        }
                    ],
                    "code": {"coding": [_coding(r.system, r.code, r.display)]},
                    "subject": _ref("Patient", r.patient_id),
                    "encounter": _ref("Encounter", r.encounter_id) if _present(r.encounter_id) else None,
                    "effectiveDateTime": _ts(r.effective_datetime),
                    **value,
                }
            )
        )
    vitals = tables["observation_vitals"]
    for obs_id, rows in vitals[vitals["patient_id"].isin(wanted)].groupby("id", sort=True):
        first = rows.iloc[0]
        quantities = [
            (
                row.system,
                row.code,
                row.display,
                _clean(
                    {
                        "value": float(row.value_quantity),
                        "unit": row.value_unit,
                        "system": UCUM,
                        "code": row.value_unit,
                    }
                ),
            )
            for row in rows.itertuples()
            if _present(row.value_quantity)
        ]
        base = {
            "resourceType": "Observation",
            "id": obs_id,
            "meta": meta,
            "status": "final",
            "category": [
                {"coding": [_coding("http://terminology.hl7.org/CodeSystem/observation-category", "vital-signs")]}
            ],
            "subject": _ref("Patient", first.patient_id),
            "encounter": _ref("Encounter", first.encounter_id) if _present(first.encounter_id) else None,
            "effectiveDateTime": _ts(first.effective_datetime),
        }
        if {q[1] for q in quantities} <= BP_COMPONENTS and len(quantities) > 1:
            base["code"] = {"coding": [_coding("http://loinc.org", BP_PANEL, "Blood pressure panel")]}
            base["component"] = [
                {"code": {"coding": [_coding(s, c, d)]}, "valueQuantity": q} for s, c, d, q in quantities
            ]
        elif quantities:
            s, c, d, q = quantities[0]
            base["code"] = {"coding": [_coding(s, c, d)]}
            base["valueQuantity"] = q
        else:
            continue
        entries[first.patient_id].append(_clean(base))
    for r in tables["medication_request"].itertuples():
        if r.patient_id not in wanted:
            continue
        entries[r.patient_id].append(
            _clean(
                {
                    "resourceType": "MedicationRequest",
                    "id": r.id,
                    "meta": meta,
                    "status": r.status,
                    "intent": r.intent,
                    "medicationCodeableConcept": {"coding": [_coding(r.system, r.code, r.display)]},
                    "subject": _ref("Patient", r.patient_id),
                    "encounter": _ref("Encounter", r.encounter_id) if _present(r.encounter_id) else None,
                    "authoredOn": _ts(r.authored_on),
                    "reasonReference": [_ref("Condition", r.reason_condition_id)]
                    if _present(r.reason_condition_id)
                    else None,
                }
            )
        )
    return {
        pid: {
            "resourceType": "Bundle",
            "type": "collection",
            "meta": meta,
            "entry": [{"fullUrl": f"{BASE_URL}/{e['resourceType']}/{e['id']}", "resource": e} for e in entries[pid]],
        }
        for pid in patient_ids
    }


def research_tables(settings: Settings) -> dict[str, pd.DataFrame]:
    from frl.spark import pathling_context

    pc = pathling_context(settings)
    names = (
        "patient",
        "encounter",
        "condition",
        "observation_labs",
        "observation_vitals",
        "medication_request",
        "readmission_cohort",
    )
    tables = {n: pc.spark.table(f"research.{n}").toPandas() for n in names}
    pc.spark.stop()
    return tables


def to_turtle(json_dir: Path, ttl_dir: Path) -> dict[str, int]:
    if not RDF_JAR.exists():
        raise FileNotFoundError(f"{RDF_JAR} missing: run `make rdf-cli`")
    proc = subprocess.run(
        ["java", "-jar", str(RDF_JAR), str(json_dir), str(ttl_dir), BASE_URL],
        capture_output=True,
        text=True,
        check=True,
    )
    summary: dict[str, int] = json.loads(proc.stdout.strip().splitlines()[-1])
    return summary


def load_store(ttl_dir: Path) -> pyoxigraph.Store:
    import pyoxigraph

    store = pyoxigraph.Store()
    for path in sorted(ttl_dir.glob("*.ttl")):
        with path.open("rb") as fh:
            store.bulk_load(fh, format=pyoxigraph.RdfFormat.TURTLE)
    return store


def sparql_queries() -> dict[str, str]:
    return {p.stem: p.read_text() for p in sorted(SPARQL_DIR.glob("*.rq"))}


def run_query(store: pyoxigraph.Store, query: str) -> list[dict[str, str | None]]:
    import pyoxigraph

    result = store.query(query)
    assert isinstance(result, pyoxigraph.QuerySolutions)
    names = [v.value for v in result.variables]
    rows = []
    for solution in result:
        row = {}
        for name in names:
            term = solution[name]
            row[name] = None if term is None else term.value
        rows.append(row)
    return rows


def run_rdf(settings: Settings) -> bool:
    log = get_logger()
    out = settings.path("rdf")
    json_dir, ttl_dir = out / "json", out / "ttl"
    for d in (json_dir, ttl_dir):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True)

    tables = research_tables(settings)
    patients = select_patients(tables, settings.rdf.sample_patients)
    bundles = build_bundles(tables, patients)
    for pid, bundle in bundles.items():
        (json_dir / f"{pid}.json").write_text(json.dumps(bundle, indent=1))
    summary = to_turtle(json_dir, ttl_dir)
    store = load_store(ttl_dir)
    log.info("rdf.loaded", triples=len(store), **summary)

    results: dict[str, dict[str, Any]] = {}
    report_dir = settings.path("reports") / "sparql"
    report_dir.mkdir(parents=True, exist_ok=True)
    for name, query in sparql_queries().items():
        rows = run_query(store, query)
        results[name] = {"rows": len(rows), "sample": rows[:10], "query": query}
        (report_dir / f"{name}.json").write_text(json.dumps(rows, indent=1))
        log.info("rdf.sparql", query=name, rows=len(rows))
    payload = {
        "run_id": run_id(),
        "patients": len(patients),
        "triples": len(store),
        **summary,
        "queries": results,
    }
    write_json(settings.path("reports") / "sparql_results.json", payload)
    update_manifest(
        "rdf",
        {
            "patients": len(patients),
            "resources": summary["resources"],
            "triples": len(store),
            "queries": {k: v["rows"] for k, v in results.items()},
        },
    )
    empty = [k for k, v in results.items() if v["rows"] == 0]
    if empty:  # possible on very small samples; the SPARQL tests still check each result against an oracle
        log.warning("rdf.empty_results", queries=empty)
    return True
