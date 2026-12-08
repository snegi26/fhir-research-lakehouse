"""M1: generate synthetic FHIR R4 data with a pinned Synthea release.

Two runs with identical seeds and reference date:

* ``data/raw/bundles/fhir``: one transaction bundle per patient plus hospital and practitioner bundles
  (loaded into HAPI by M2).
* ``data/raw/bulk/fhir``: Bulk Data style NDJSON, one file per resource type (read by Pathling in M3).

Location is Ontario via ``synthea-international/ca``, put on the classpath ahead of the jar. If that fails,
generation falls back to Synthea's default US demographics and records the fallback in the manifest
(spec M1, ADR 0002).
"""

from __future__ import annotations

import contextvars
import hashlib
import json
import re
import shutil
import subprocess
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from frl.config import REPO_ROOT, Settings
from frl.log import get_logger
from frl.util import sha256_file, update_manifest

SYNTHEA_PROPERTIES = REPO_ROOT / "config" / "synthea.properties"
US_FALLBACK_STATE = "Massachusetts"
_RECORDS_RE = re.compile(r"Records: total=(\d+), alive=(\d+), dead=(\d+)")


class GenerationError(RuntimeError):
    """Raised when Synthea output fails an acceptance check."""


@dataclass(frozen=True)
class SyntheaRun:
    total: int
    alive: int
    dead: int


def jar_path(settings: Settings) -> Path:
    return settings.path("vendor") / f"synthea-{settings.synthea.version}-with-dependencies.jar"


def overlay_path(settings: Settings) -> Path:
    return settings.path("vendor") / "overlay-ca"


def ensure_synthea(settings: Settings) -> None:
    """Download the pinned Synthea jar (sha256-verified) and the pinned Canadian config overlay."""
    log = get_logger()
    jar = jar_path(settings)
    jar.parent.mkdir(parents=True, exist_ok=True)
    if not jar.exists() or sha256_file(jar) != settings.synthea.jar_sha256:
        log.info("synthea.download", url=settings.synthea.jar_url)
        tmp = jar.with_suffix(".part")
        with httpx.stream("GET", settings.synthea.jar_url, follow_redirects=True, timeout=600) as resp:
            resp.raise_for_status()
            with tmp.open("wb") as fh:
                for chunk in resp.iter_bytes():
                    fh.write(chunk)
        digest = sha256_file(tmp)
        if digest != settings.synthea.jar_sha256:
            tmp.unlink()
            raise GenerationError(f"Synthea jar sha256 mismatch: {digest}")
        tmp.replace(jar)

    if settings.synthea.location == "ca" and not (overlay_path(settings) / "geography").exists():
        _fetch_ca_overlay(settings)


def _fetch_ca_overlay(settings: Settings) -> None:
    """Shallow-fetch synthea-international at a pinned commit and copy ``ca/src/main/resources``.

    The upstream ``synthea.properties`` is dropped so the jar's (newer) defaults still load;
    the CA-specific keys live in ``config/synthea.properties``.
    """
    log = get_logger()
    checkout = settings.path("vendor") / "synthea-international"
    if not (checkout / ".git").exists():
        checkout.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-q", str(checkout)], check=True)
        subprocess.run(
            ["git", "-C", str(checkout), "remote", "add", "origin", settings.synthea.international_repo],
            check=True,
        )
    log.info("synthea.overlay.fetch", commit=settings.synthea.international_commit)
    subprocess.run(
        [
            "git",
            "-C",
            str(checkout),
            "fetch",
            "-q",
            "--depth",
            "1",
            "origin",
            settings.synthea.international_commit,
        ],
        check=True,
    )
    subprocess.run(["git", "-C", str(checkout), "checkout", "-q", "FETCH_HEAD"], check=True)
    overlay = overlay_path(settings)
    if overlay.exists():
        shutil.rmtree(overlay)
    shutil.copytree(checkout / "ca" / "src" / "main" / "resources", overlay)
    (overlay / "synthea.properties").unlink(missing_ok=True)


def _us_properties(settings: Settings) -> Path:
    """Copy of ``config/synthea.properties`` without the Canadian geography/provider/payer keys."""
    out = settings.path("state") / "synthea-us.properties"
    out.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        line for line in SYNTHEA_PROPERTIES.read_text().splitlines() if not line.startswith(("generate.", "# Ontario"))
    ]
    out.write_text("\n".join(lines) + "\n")
    return out


def run_synthea(settings: Settings, out_dir: Path, *, bulk: bool, location: str) -> SyntheaRun:
    """Run Synthea once into ``out_dir`` (wiped first so reruns are idempotent)."""
    log = get_logger()
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    s = settings.synthea
    if location == "ca":
        classpath = f"{overlay_path(settings)}:{jar_path(settings)}"
        props, state = SYNTHEA_PROPERTIES, s.state
    else:
        classpath, props, state = str(jar_path(settings)), _us_properties(settings), US_FALLBACK_STATE
    cmd = [
        "java",
        "-Xmx4g",
        "-cp",
        classpath,
        "App",
        "-c",
        str(props),
        "-p",
        str(s.population),
        "-s",
        str(s.seed),
        "-cs",
        str(s.clinician_seed),
        "-r",
        s.reference_date,
        "-e",  # end the simulation on the reference date too; by default it runs to the wall clock
        s.reference_date,
        f"--exporter.baseDirectory={out_dir}/",
        f"--exporter.fhir.bulk_data={'true' if bulk else 'false'}",
        f"--exporter.fhir.transaction_bundle={'false' if bulk else 'true'}",
        f"--generate.thread_pool_size={s.threads}",
        state,
    ]
    log.info("synthea.run", out_dir=str(out_dir), bulk=bulk, location=location)
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=REPO_ROOT, check=False)
    match = _RECORDS_RE.search(proc.stdout)
    if proc.returncode != 0 or match is None:
        log.error("synthea.failed", returncode=proc.returncode, stderr=proc.stderr[-2000:])
        raise GenerationError(f"Synthea failed (exit {proc.returncode}) for location={location}")
    run = SyntheaRun(*(int(g) for g in match.groups()))
    log.info("synthea.done", total=run.total, alive=run.alive, dead=run.dead)
    return run


def normalize_bulk_files(fhir_dir: Path) -> None:
    """Rename ``Organization.<timestamp>.ndjson`` style files to ``Organization.ndjson``.

    Pathling's NDJSON reader maps file name to resource type; Synthea writes provider resources
    with a timestamp suffix and repeats a provider once per referencing patient, so merged files are
    de-duplicated by resource id (first occurrence wins).
    """
    for path in sorted(fhir_dir.glob("*.*.ndjson")):
        target = fhir_dir / f"{path.name.split('.')[0]}.ndjson"
        lines = target.read_text().splitlines() if target.exists() else []
        seen: set[str] = set()
        unique = []
        for line in [*lines, *path.read_text().splitlines()]:
            if not line.strip():
                continue
            rid = json.loads(line)["id"]
            if rid not in seen:
                seen.add(rid)
                unique.append(line)
        target.write_text("\n".join(unique) + "\n")
        path.unlink()


def summarize_bundles(fhir_dir: Path) -> dict[str, Any]:
    hospital = sorted(fhir_dir.glob("hospitalInformation*.json"))
    practitioner = sorted(fhir_dir.glob("practitionerInformation*.json"))
    special = {*hospital, *practitioner}
    patients = sorted(p for p in fhir_dir.glob("*.json") if p not in special)
    counts: Counter[str] = Counter()
    patient_ids: list[str] = []
    deceased = 0
    hashes = []
    for path in patients:
        bundle = json.loads(path.read_text())
        for entry in bundle["entry"]:
            res = entry["resource"]
            counts[res["resourceType"]] += 1
            if res["resourceType"] == "Patient":
                patient_ids.append(res["id"])
                deceased += "deceasedDateTime" in res
        hashes.append(f"{path.name}:{sha256_file(path)}")
    aggregate = hashlib.sha256("\n".join(hashes).encode()).hexdigest()
    return {
        "patient_bundles": len(patients),
        "deceased_patients": deceased,
        "hospital_bundles": [p.name for p in hospital],
        "practitioner_bundles": [p.name for p in practitioner],
        "resource_counts": dict(sorted(counts.items())),
        "patient_bundles_sha256": aggregate,
        "provider_bundle_sha256": {p.name: sha256_file(p) for p in sorted(special)},
        "_patient_ids": sorted(patient_ids),
    }


def summarize_bulk(fhir_dir: Path) -> dict[str, Any]:
    files = {}
    patient_ids: list[str] = []
    for path in sorted(fhir_dir.glob("*.ndjson")):
        with path.open() as fh:
            lines = sum(1 for _ in fh)
        files[path.name] = {"lines": lines, "sha256": sha256_file(path)}
        if path.name == "Patient.ndjson":
            patient_ids = sorted(json.loads(line)["id"] for line in path.read_text().splitlines() if line)
    return {"ndjson": files, "_patient_ids": patient_ids}


def _run_both(settings: Settings, raw: Path, location: str) -> tuple[SyntheaRun, SyntheaRun]:
    """Run the bundle and bulk exports side by side.

    Each Synthea process is single-threaded (``synthea.threads: 1``) because its multithreaded
    generator is not reproducible at 1,000 patients; running the two exports concurrently recovers
    most of the wall-clock time.
    """
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(contextvars.copy_context().run, run_synthea, settings, raw / sub, bulk=bulk, location=location)
            for sub, bulk in (("bundles", False), ("bulk", True))
        ]
        bundle_run, bulk_run = (f.result() for f in futures)
    return bundle_run, bulk_run


def generate(settings: Settings) -> dict[str, Any]:
    """Run M1 end to end and write the ``generation`` section of ``data/manifest.json``."""
    log = get_logger()
    ensure_synthea(settings)
    raw = settings.path("raw")
    location = settings.synthea.location
    fallback_reason = None
    try:
        run, bulk_run = _run_both(settings, raw, location)
    except GenerationError as exc:
        if location != "ca":
            raise
        fallback_reason = str(exc)
        log.warning("synthea.location_fallback", reason=fallback_reason)
        location = "us"
        run, bulk_run = _run_both(settings, raw, location)
    normalize_bulk_files(raw / "bulk" / "fhir")

    bundles = summarize_bundles(raw / "bundles" / "fhir")
    bulk = summarize_bulk(raw / "bulk" / "fhir")
    _check_acceptance(run, bulk_run, bundles, bulk)

    manifest = {
        "synthea_version": settings.synthea.version,
        "synthea_jar_sha256": settings.synthea.jar_sha256,
        "seed": settings.synthea.seed,
        "clinician_seed": settings.synthea.clinician_seed,
        "reference_date": settings.synthea.reference_date,
        "end_date": settings.synthea.reference_date,
        "population": settings.synthea.population,
        "location": {
            "requested": settings.synthea.location,
            "used": location,
            "state": settings.synthea.state if location == "ca" else US_FALLBACK_STATE,
            "fallback": fallback_reason is not None,
            "fallback_reason": fallback_reason,
            "international_commit": settings.synthea.international_commit if location == "ca" else None,
        },
        "records": {"total": run.total, "alive": run.alive, "dead": run.dead},
        "bundles": {k: v for k, v in bundles.items() if not k.startswith("_")},
        "bulk": {k: v for k, v in bulk.items() if not k.startswith("_")},
        "excluded_resource_types": _excluded_types(),
    }
    update_manifest("generation", manifest)
    log.info("generate.complete", patients=bundles["patient_bundles"])
    return manifest


def synthea_property(key: str) -> str | None:
    """Value of ``key`` in ``config/synthea.properties`` (None if absent)."""
    for line in SYNTHEA_PROPERTIES.read_text().splitlines():
        name, sep, value = line.partition("=")
        if sep and name.strip() == key:
            return value.strip()
    return None


def _excluded_types() -> list[str]:
    raw = synthea_property("exporter.fhir.excluded_resources") or ""
    return [t.strip() for t in raw.split(",") if t.strip()]


def _check_acceptance(run: SyntheaRun, bulk_run: SyntheaRun, bundles: dict[str, Any], bulk: dict[str, Any]) -> None:
    problems = []
    if bundles["patient_bundles"] != run.total:
        problems.append(f"patient bundles {bundles['patient_bundles']} != Synthea records {run.total}")
    if not bundles["hospital_bundles"] or not bundles["practitioner_bundles"]:
        problems.append("hospital or practitioner bundle missing")
    if bundles["_patient_ids"] != bulk["_patient_ids"] or run != bulk_run:
        problems.append("bundle and bulk runs differ: seeds/reference date are not reproducible")
    required = {
        "Patient.ndjson",
        "Encounter.ndjson",
        "Condition.ndjson",
        "Observation.ndjson",
        "MedicationRequest.ndjson",
        "Procedure.ndjson",
        "Organization.ndjson",
        "Practitioner.ndjson",
    }
    missing = required - set(bulk["ndjson"])
    if missing:
        problems.append(f"missing NDJSON files: {sorted(missing)}")
    if problems:
        raise GenerationError("; ".join(problems))
