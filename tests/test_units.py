"""Unit tests that need no server, Spark or generated data."""

from __future__ import annotations

import json
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from frl import generate
from frl.config import load_settings
from frl.deid import (
    SUPPRESSED,
    age_band,
    date_shift_days,
    k_anonymize,
    pseudonym,
    region_of,
)
from frl.load_fhir import BundleFile, expected_counts, ordered_bundles, write_reconciliation
from frl.views import load_views

KEY = bytes(range(32))


def test_settings_env_override() -> None:
    settings = load_settings(env={"FRL_SYNTHEA__POPULATION": "50", "FRL_DEID__K_THRESHOLD": "7"})
    assert settings.synthea.population == 50
    assert settings.deid.k_threshold == 7


def test_pseudonym_is_keyed_and_stable() -> None:
    a = pseudonym(KEY, "Patient", "Patient/abc")
    assert a == pseudonym(KEY, "Patient", "Patient/abc")
    assert a != pseudonym(bytes(32), "Patient", "Patient/abc")
    assert a != pseudonym(KEY, "Encounter", "Patient/abc")
    assert len(a) == 32 and "abc" not in a


def test_date_shift_bounds() -> None:
    shifts = [date_shift_days(KEY, f"p{i}", 180) for i in range(2000)]
    assert all(-180 <= s <= 180 and s != 0 for s in shifts)
    assert len(set(shifts)) > 200


@pytest.mark.parametrize(("age", "band"), [(0, "0-17"), (17, "0-17"), (18, "18-39"), (64, "40-64"), (95, "80+")])
def test_age_band(age: int, band: str) -> None:
    assert age_band(age) == band


def test_region_of() -> None:
    assert region_of("M5V", "Ontario", "CA") == "ON-TORONTO"
    assert region_of("X0A", "Nunavut", "CA") == "CA-OTHER"
    assert region_of("02139", "Massachusetts", "US") == "MASSACHUSETTS"


def test_k_anonymize_reaches_threshold() -> None:
    rows = (
        [{"age_band": "40-64", "sex": "female", "region": "ON-EAST"}] * 10
        + [{"age_band": "40-64", "sex": "female", "region": "ON-NORTH"}] * 2
        + [{"age_band": "80+", "sex": "male", "region": "ON-NORTH"}] * 3
        + [{"age_band": "0-17", "sex": "male", "region": "ON-EAST"}] * 1
    )
    kept, report = k_anonymize(rows, ["age_band", "sex", "region"], 5)
    classes = Counter((r["age_band"], r["sex"], r["region"]) for r in kept)
    assert min(classes.values()) >= 5
    assert report.k_before == 1 and report.k_after >= 5
    assert report.cells_suppressed["region"] == 6
    assert any(r["region"] == SUPPRESSED for r in kept)
    assert len(kept) + report.rows_removed == len(rows)


def _bundle(path: Path, entries: list[dict[str, object]]) -> None:
    path.write_text(json.dumps({"resourceType": "Bundle", "type": "transaction", "entry": entries}))


def test_ordered_bundles_and_expected_counts(tmp_path: Path) -> None:
    org = {
        "resource": {"resourceType": "Organization"},
        "request": {"method": "POST", "ifNoneExist": "identifier=x|1"},
    }
    _bundle(tmp_path / "hospitalInformation1.json", [org, org])
    _bundle(tmp_path / "practitionerInformation1.json", [{"resource": {"resourceType": "Practitioner"}}])
    _bundle(tmp_path / "Ann1_Lee2_u1.json", [{"resource": {"resourceType": "Patient"}, "request": {}}])
    bundles = ordered_bundles(tmp_path)
    assert [b.kind for b in bundles] == ["hospital", "practitioner", "patient"]
    assert expected_counts(bundles) == Counter({"Organization": 1, "Practitioner": 1, "Patient": 1})
    assert isinstance(bundles[0], BundleFile)


def test_reconciliation_counts_mismatches(tmp_path: Path) -> None:
    out = tmp_path / "r.csv"
    assert write_reconciliation(out, {"Patient": 2, "Encounter": 3}, {"Patient": 2, "Encounter": 2}) == 1
    assert "MISMATCH" in out.read_text()


def test_views_parse_and_minimize() -> None:
    views = {v.name: v for v in load_views()}
    assert set(views) == {
        "patient_v",
        "encounter_v",
        "condition_v",
        "observation_labs_v",
        "observation_vitals_v",
        "medication_request_v",
        "procedure_v",
    }
    for spec in views.values():
        names = [c.name for c in spec.columns]
        assert names[0] == "id" and len(names) == len(set(names))
        assert all(c.description for c in spec.columns), spec.name
        if spec.name != "patient_v":
            assert {"system", "code"} <= set(names) or {"type_system", "type_code"} <= set(names)
    vitals = views["observation_vitals_v"]
    assert any("component" in c.path for c in vitals.columns)


def test_synthea_command_pins_dates_and_threads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Reproducibility needs seeds, -r and -e pinned to the reference date, and one thread (ADR 0002)."""
    captured: list[list[str]] = []

    def fake_run(cmd: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        captured.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="Records: total=3, alive=2, dead=1", stderr="")

    monkeypatch.setattr(generate.subprocess, "run", fake_run)
    settings = load_settings()
    run = generate.run_synthea(settings, tmp_path, bulk=True, location="ca")
    cmd = captured[0]
    ref = settings.synthea.reference_date
    assert run == generate.SyntheaRun(3, 2, 1)
    assert cmd[cmd.index("-r") + 1] == ref and cmd[cmd.index("-e") + 1] == ref
    assert cmd[cmd.index("-s") + 1] == str(settings.synthea.seed)
    assert "--generate.thread_pool_size=1" in cmd
