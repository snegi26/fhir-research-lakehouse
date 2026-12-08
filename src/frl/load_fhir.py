"""M2: load Synthea transaction bundles into HAPI FHIR and reconcile resource counts.

Load order is mandatory: hospital bundle, then practitioner bundle, then patient bundles. Patient bundles
point at Organization/Practitioner through conditional references (``Practitioner?identifier=...``), which
HAPI resolves at transaction time, so the targets must already exist.

The loader is resumable: each successful bundle is appended to ``data/state/load_state.jsonl`` with its
sha256 and skipped on the next run. Patient bundles use plain POST, so loading one twice would duplicate it.
"""

from __future__ import annotations

import asyncio
import csv
import json
import random
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from frl.config import Settings
from frl.log import get_logger
from frl.util import sha256_file, update_manifest

FHIR_JSON = "application/fhir+json"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class LoadError(RuntimeError):
    """Raised when a bundle cannot be loaded after all retries."""


@dataclass(frozen=True)
class BundleFile:
    path: Path
    kind: str  # "hospital" | "practitioner" | "patient"

    @property
    def name(self) -> str:
        return self.path.name


def ordered_bundles(fhir_dir: Path) -> list[BundleFile]:
    """Hospital bundles, then practitioner bundles, then patient bundles (sorted for determinism)."""
    hospital = sorted(fhir_dir.glob("hospitalInformation*.json"))
    practitioner = sorted(fhir_dir.glob("practitionerInformation*.json"))
    special = {*hospital, *practitioner}
    patients = sorted(p for p in fhir_dir.glob("*.json") if p not in special)
    return (
        [BundleFile(p, "hospital") for p in hospital]
        + [BundleFile(p, "practitioner") for p in practitioner]
        + [BundleFile(p, "patient") for p in patients]
    )


def expected_counts(bundles: list[BundleFile]) -> Counter[str]:
    """Resource counts the server should hold after loading ``bundles``.

    Conditional creates (``ifNoneExist``) collapse duplicates, so those are counted once per
    (type, condition).
    """
    counts: Counter[str] = Counter()
    conditional: set[tuple[str, str]] = set()
    for bundle in bundles:
        for entry in json.loads(bundle.path.read_text())["entry"]:
            rtype = entry["resource"]["resourceType"]
            cond = entry.get("request", {}).get("ifNoneExist")
            if cond:
                if (rtype, cond) in conditional:
                    continue
                conditional.add((rtype, cond))
            counts[rtype] += 1
    return counts


class LoadState:
    """Append-only record of bundles loaded into the current server database."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.loaded: dict[str, str] = {}
        if path.exists():
            for line in path.read_text().splitlines():
                rec = json.loads(line)
                if rec.get("status") == "loaded":
                    self.loaded[rec["file"]] = rec["sha256"]

    def is_loaded(self, bundle: BundleFile, digest: str) -> bool:
        return self.loaded.get(bundle.name) == digest

    def record(self, payload: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a") as fh:
            fh.write(json.dumps(payload, sort_keys=True) + "\n")
        if payload["status"] == "loaded":
            self.loaded[payload["file"]] = payload["sha256"]

    def reset(self) -> None:
        self.path.unlink(missing_ok=True)
        self.loaded = {}


async def wait_for_server(client: httpx.AsyncClient, attempts: int = 90, delay: float = 4.0) -> None:
    for _ in range(attempts):
        try:
            resp = await client.get("/metadata")
            if resp.status_code == 200:
                return
        except httpx.TransportError:
            pass
        await asyncio.sleep(delay)
    raise LoadError("FHIR server did not answer /metadata")


async def post_bundle(
    client: httpx.AsyncClient, bundle: BundleFile, max_retries: int
) -> tuple[httpx.Response, int]:
    """POST a transaction bundle, retrying on 429/5xx and transport errors with jittered backoff."""
    body = bundle.path.read_bytes()
    attempt = 0
    while True:
        attempt += 1
        try:
            resp = await client.post("/", content=body, headers={"Content-Type": FHIR_JSON})
            if resp.status_code not in RETRYABLE_STATUS:
                return resp, attempt
            reason = f"HTTP {resp.status_code}"
        except httpx.TransportError as exc:
            reason = type(exc).__name__
        if attempt > max_retries:
            raise LoadError(f"{bundle.name}: gave up after {attempt} attempts ({reason})")
        delay = min(60.0, 2.0**attempt) * (0.5 + random.random() / 2)
        get_logger().warning("load.retry", file=bundle.name, attempt=attempt, reason=reason, delay=delay)
        await asyncio.sleep(delay)


async def _load_one(
    client: httpx.AsyncClient, bundle: BundleFile, state: LoadState, settings: Settings
) -> None:
    log = get_logger(file=bundle.name, kind=bundle.kind)
    digest = sha256_file(bundle.path)
    if state.is_loaded(bundle, digest):
        log.debug("load.skip")
        return
    started = time.monotonic()
    resp, attempts = await post_bundle(client, bundle, settings.fhir_server.max_retries)
    elapsed = round(time.monotonic() - started, 3)
    entries = len(json.loads(bundle.path.read_text())["entry"])
    record = {
        "file": bundle.name,
        "kind": bundle.kind,
        "sha256": digest,
        "http_status": resp.status_code,
        "entries": entries,
        "attempts": attempts,
        "seconds": elapsed,
        "status": "loaded" if resp.is_success else "failed",
    }
    state.record(record)
    if not resp.is_success:
        log.error("load.failed", http_status=resp.status_code, body=resp.text[:1000])
        raise LoadError(f"{bundle.name}: HTTP {resp.status_code}")
    log.info("load.bundle", entries=entries, seconds=elapsed, attempts=attempts)


async def server_counts(client: httpx.AsyncClient, resource_types: list[str]) -> dict[str, int]:
    counts = {}
    for rtype in resource_types:
        resp = await client.get(f"/{rtype}", params={"_summary": "count"})
        resp.raise_for_status()
        counts[rtype] = int(resp.json().get("total", 0))
    return counts


async def load_all(settings: Settings) -> dict[str, Any]:
    log = get_logger()
    bundles = ordered_bundles(settings.path("raw") / "bundles" / "fhir")
    if not bundles:
        raise LoadError("no bundles found: run `make generate` first")
    state = LoadState(settings.path("state") / "load_state.jsonl")
    limits = httpx.Limits(max_connections=settings.fhir_server.concurrency * 2)
    async with httpx.AsyncClient(
        base_url=settings.fhir_server.base_url, timeout=settings.fhir_server.timeout_seconds, limits=limits
    ) as client:
        await wait_for_server(client)
        if state.loaded and (await server_counts(client, ["Patient"]))["Patient"] == 0:
            log.warning("load.state_reset", reason="server is empty but state lists loaded bundles")
            state.reset()

        started = time.monotonic()
        # Providers first, one at a time: patient bundles depend on them.
        for bundle in (b for b in bundles if b.kind != "patient"):
            await _load_one(client, bundle, state, settings)

        sem = asyncio.Semaphore(settings.fhir_server.concurrency)

        async def bounded(bundle: BundleFile) -> None:
            async with sem:
                await _load_one(client, bundle, state, settings)

        await asyncio.gather(*(bounded(b) for b in bundles if b.kind == "patient"))
        load_seconds = round(time.monotonic() - started, 1)

        expected = expected_counts(bundles)
        actual = await server_counts(client, sorted(expected))
    return {
        "expected": dict(expected),
        "actual": actual,
        "load_seconds": load_seconds,
        "bundles": len(bundles),
    }


def write_reconciliation(path: Path, expected: dict[str, int], actual: dict[str, int]) -> int:
    """Write the per-type reconciliation CSV; return the number of mismatched resource types."""
    path.parent.mkdir(parents=True, exist_ok=True)
    mismatches = 0
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["resource_type", "expected_from_bundles", "server_count", "difference", "status"])
        for rtype in sorted(expected):
            diff = actual.get(rtype, 0) - expected[rtype]
            mismatches += diff != 0
            writer.writerow(
                [rtype, expected[rtype], actual.get(rtype, 0), diff, "ok" if diff == 0 else "MISMATCH"]
            )
    return mismatches


def load_and_reconcile(settings: Settings) -> bool:
    log = get_logger()
    result = asyncio.run(load_all(settings))
    report = settings.path("reports") / "load_reconciliation.csv"
    mismatches = write_reconciliation(report, result["expected"], result["actual"])
    update_manifest(
        "load",
        {
            "server": settings.fhir_server.base_url,
            "bundles": result["bundles"],
            "resources_expected": sum(result["expected"].values()),
            "resources_on_server": sum(result["actual"].values()),
            "mismatched_types": mismatches,
            "load_seconds_this_run": result["load_seconds"],
        },
    )
    if mismatches:
        log.error("load.reconciliation_failed", mismatches=mismatches, report=str(report))
        return False
    log.info("load.reconciled", resources=sum(result["actual"].values()), report=str(report))
    return True
