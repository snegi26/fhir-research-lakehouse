"""M5 acceptance: Turtle parses; each SPARQL query matches an oracle computed from the source JSON bundles."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pytest
import rdflib

from frl.config import Settings
from frl.rdf import BASE_URL, load_store, run_query, sparql_queries

pytestmark = pytest.mark.spark

Resources = dict[str, list[dict[str, Any]]]


@pytest.fixture(scope="module")
def rdf_dir(settings: Settings) -> Path:
    path = settings.path("rdf")
    if not any((path / "ttl").glob("*.ttl")):
        pytest.skip("no Turtle output (run `make rdf`)")
    return path


@pytest.fixture(scope="module")
def store(rdf_dir: Path) -> Any:
    return load_store(rdf_dir / "ttl")


@pytest.fixture(scope="module")
def resources(rdf_dir: Path) -> Resources:
    out: Resources = defaultdict(list)
    for path in sorted((rdf_dir / "json").glob("*.json")):
        for entry in json.loads(path.read_text())["entry"]:
            out[entry["resource"]["resourceType"]].append(entry["resource"])
    return out


def _iri(ref: str) -> str:
    return f"{BASE_URL}/{ref}"


def _code(cc: dict[str, Any]) -> str:
    return str(cc["coding"][0]["code"])


def _run(store: Any, name: str) -> list[dict[str, Any]]:
    return run_query(store, sparql_queries()[name])


def test_turtle_files_parse(rdf_dir: Path, resources: Resources, store: Any) -> None:
    files = sorted((rdf_dir / "ttl").glob("*.ttl"))
    assert len(files) == len(list((rdf_dir / "json").glob("*.json")))
    graph = rdflib.Graph().parse(files[0], format="turtle")
    assert len(graph) > 0
    roots = run_query(
        store,
        "PREFIX fhir: <http://hl7.org/fhir/> SELECT (COUNT(?r) AS ?n) WHERE { ?r fhir:nodeRole fhir:treeRoot }",
    )
    assert int(roots[0]["n"]) == sum(len(v) for v in resources.values())


def test_q1_diabetes_hba1c(store: Any, resources: Resources) -> None:
    diabetic = {c["subject"]["reference"] for c in resources["Condition"] if _code(c["code"]) == "44054006"}
    high: dict[str, list[float]] = defaultdict(list)
    for o in resources["Observation"]:
        is_high_hba1c = _code(o["code"]) == "4548-4" and o.get("valueQuantity", {}).get("value", 0) > 7
        if is_high_hba1c and o["subject"]["reference"] in diabetic:
            high[o["subject"]["reference"]].append(o["valueQuantity"]["value"])
    expected = {_iri(p): (max(v), len(v)) for p, v in high.items()}
    rows = _run(store, "q1_diabetes_hba1c_over_7")
    got = {r["patient"]: (float(r["max_hba1c"]), int(r["high_results"])) for r in rows}
    assert got.keys() == expected.keys()
    for key, (mx, n) in expected.items():
        assert got[key][0] == pytest.approx(mx)
        assert got[key][1] == n


def test_q2_encounters_by_class(store: Any, resources: Resources) -> None:
    expected = Counter((_iri(e["subject"]["reference"]), e["class"]["code"]) for e in resources["Encounter"])
    rows = _run(store, "q2_encounters_by_class")
    assert {(r["patient"], r["class"]): int(r["encounters"]) for r in rows} == dict(expected)


def test_q3_medication_for_condition(store: Any, resources: Resources) -> None:
    conditions = {f"Condition/{c['id']}": _code(c["code"]) for c in resources["Condition"]}
    expected: Counter[tuple[str, str]] = Counter()
    for m in resources["MedicationRequest"]:
        for ref in m.get("reasonReference", []):
            if ref["reference"] in conditions:
                expected[(conditions[ref["reference"]], _code(m["medicationCodeableConcept"]))] += 1
    rows = _run(store, "q3_medication_for_condition")
    assert {(r["condition_code"], r["rxnorm"]): int(r["requests"]) for r in rows} == dict(expected)


def test_q4_top_conditions(store: Any, resources: Resources) -> None:
    patients: dict[str, set[str]] = defaultdict(set)
    for c in resources["Condition"]:
        patients[_code(c["code"])].add(c["subject"]["reference"])
    counts = {code: len(p) for code, p in patients.items()}
    rows = _run(store, "q4_top_conditions")
    assert len(rows) == min(20, len(counts))
    for r in rows:
        assert int(r["patients"]) == counts[r["code"]]
    assert int(rows[-1]["patients"]) >= sorted(counts.values(), reverse=True)[len(rows) - 1]


def test_q5_systolic_over_140(store: Any, resources: Resources) -> None:
    high: dict[str, list[float]] = defaultdict(list)
    for o in resources["Observation"]:
        if _code(o["code"]) != "85354-9":
            continue
        for comp in o.get("component", []):
            if _code(comp["code"]) == "8480-6" and comp["valueQuantity"]["value"] > 140:
                high[_iri(o["subject"]["reference"])].append(comp["valueQuantity"]["value"])
    rows = _run(store, "q5_systolic_over_140")
    got = {r["patient"]: (int(r["high_readings"]), float(r["max_systolic"])) for r in rows}
    assert got.keys() == high.keys()
    for key, values in high.items():
        assert got[key][0] == len(values)
        assert got[key][1] == pytest.approx(max(values))


def test_subset_is_research_zone_only(resources: Resources, settings: Settings) -> None:
    """Re-serialized resources carry pseudonymous ids and no direct identifiers."""
    for patient in resources["Patient"]:
        assert set(patient) <= {"resourceType", "id", "meta", "gender", "deceasedDateTime", "address"}
        assert len(patient["id"]) == 32
        for address in patient.get("address", []):
            assert set(address) <= {"district", "country"}
    recorded = json.loads((settings.path("reports") / "sparql_results.json").read_text())["patients"]
    assert 0 < len(resources["Patient"]) == recorded <= settings.rdf.sample_patients
