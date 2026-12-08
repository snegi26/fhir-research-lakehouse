"""M2 interop checks against the running HAPI server (``make load`` runs these)."""

from __future__ import annotations

import asyncio
import csv
import json
from collections import Counter
from pathlib import Path

import httpx
import pytest
import rdflib

from frl.bulk_export import bulk_export
from frl.config import Settings
from frl.load_fhir import load_all

pytestmark = pytest.mark.server


def _bundle_resources(bundles_dir: Path, rtype: str) -> list[dict[str, object]]:
    out = []
    for path in sorted(bundles_dir.glob("*_*.json")):
        out += [
            e["resource"]
            for e in json.loads(path.read_text())["entry"]
            if e["resource"]["resourceType"] == rtype
        ]
    return out


def test_reconciliation_report_has_no_mismatch(settings: Settings) -> None:
    with (settings.path("reports") / "load_reconciliation.csv").open() as fh:
        rows = list(csv.DictReader(fh))
    assert rows
    assert all(r["status"] == "ok" for r in rows), [r for r in rows if r["status"] != "ok"]


def test_search_patient_by_birthdate(fhir: httpx.Client) -> None:
    bundle = fhir.get("/Patient", params={"birthdate": "ge1980-01-01", "_count": 200}).json()
    births = [e["resource"]["birthDate"] for e in bundle.get("entry", [])]
    assert births, "expected patients born on or after 1980"
    assert all(b >= "1980-01-01" for b in births)


def test_search_condition_by_snomed_code(fhir: httpx.Client, bundles_dir: Path) -> None:
    codes = Counter(
        c["code"]["coding"][0]["code"]  # type: ignore[index]
        for c in _bundle_resources(bundles_dir, "Condition")
    )
    code, expected = codes.most_common(1)[0]
    resp = fhir.get("/Condition", params={"code": f"http://snomed.info/sct|{code}", "_summary": "count"})
    assert resp.json()["total"] == expected


def test_search_observation_by_loinc_with_include_subject(fhir: httpx.Client) -> None:
    # 8302-2 Body height: recorded for every Synthea patient at wellness visits.
    bundle = fhir.get(
        "/Observation",
        params={"code": "http://loinc.org|8302-2", "_include": "Observation:subject", "_count": 20},
    ).json()
    modes = Counter(e["search"]["mode"] for e in bundle["entry"])
    assert modes["match"] > 0
    assert modes["include"] > 0
    included = {f"Patient/{e['resource']['id']}" for e in bundle["entry"] if e["search"]["mode"] == "include"}
    subjects = {
        e["resource"]["subject"]["reference"] for e in bundle["entry"] if e["search"]["mode"] == "match"
    }
    assert subjects <= included


def test_patient_everything(fhir: httpx.Client) -> None:
    pid = fhir.get("/Patient", params={"_count": 1, "_elements": "id"}).json()["entry"][0]["resource"]["id"]
    bundle = fhir.get(f"/Patient/{pid}/$everything", params={"_count": 500}).json()
    types = {e["resource"]["resourceType"] for e in bundle["entry"]}
    assert {"Patient", "Encounter"} <= types


def test_server_turtle_output_parses(fhir: httpx.Client) -> None:
    pid = fhir.get("/Patient", params={"_count": 1, "_elements": "id"}).json()["entry"][0]["resource"]["id"]
    resp = fhir.get(f"/Patient/{pid}", headers={"Accept": "application/fhir+turtle"})
    assert resp.status_code == 200
    graph = rdflib.Graph().parse(data=resp.text, format="turtle")
    assert len(graph) > 10


def test_reload_is_idempotent(settings: Settings, fhir: httpx.Client) -> None:
    before = fhir.get("/Observation", params={"_summary": "count"}).json()["total"]
    result = asyncio.run(load_all(settings))
    assert result["actual"]["Observation"] == before


def test_bulk_export_patient_count(settings: Settings, fhir: httpx.Client) -> None:
    total = fhir.get("/Patient", params={"_summary": "count"}).json()["total"]
    counts = bulk_export(settings, types=("Patient",))
    assert counts["Patient"] == total
