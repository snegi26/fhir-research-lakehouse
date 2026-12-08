"""FHIR Bulk Data ``$export`` client (async kick-off, poll, download NDJSON).

Demonstrates the Bulk Data Access IG against the local HAPI server. The lakehouse itself reads
Synthea's own bulk NDJSON (``data/raw/bulk``) so M3 does not depend on the server being up.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import httpx

from frl.config import Settings
from frl.log import get_logger

DEFAULT_TYPES = ("Patient", "Encounter", "Condition")


class BulkExportError(RuntimeError):
    """Raised when the export job fails or times out."""


def kick_off(client: httpx.Client, types: tuple[str, ...]) -> str:
    resp = client.get(
        "/$export",
        params={"_type": ",".join(types), "_outputFormat": "application/fhir+ndjson"},
        headers={"Accept": "application/fhir+json", "Prefer": "respond-async"},
    )
    if resp.status_code != 202 or "Content-Location" not in resp.headers:
        raise BulkExportError(f"kick-off failed: HTTP {resp.status_code} {resp.text[:300]}")
    return resp.headers["Content-Location"]


def poll(client: httpx.Client, status_url: str, timeout_s: float = 600) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        resp = client.get(status_url, headers={"Accept": "application/json"})
        if resp.status_code == 200:
            manifest: dict[str, Any] = resp.json()
            return manifest
        if resp.status_code != 202:
            raise BulkExportError(f"status poll failed: HTTP {resp.status_code} {resp.text[:300]}")
        time.sleep(float(resp.headers.get("Retry-After", "2")))
    raise BulkExportError("export did not complete in time")


def download(client: httpx.Client, manifest: dict[str, Any], out_dir: Path) -> dict[str, int]:
    """Download every output file; returns line counts per resource type."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.ndjson"):
        old.unlink()
    counts: dict[str, int] = {}
    for item in manifest.get("output", []):
        rtype = item["type"]
        resp = client.get(item["url"], headers={"Accept": "application/fhir+ndjson"})
        resp.raise_for_status()
        lines = [line for line in resp.text.splitlines() if line.strip()]
        with (out_dir / f"{rtype}.ndjson").open("a") as fh:
            fh.write("\n".join(lines) + "\n")
        counts[rtype] = counts.get(rtype, 0) + len(lines)
    return counts


def bulk_export(settings: Settings, types: tuple[str, ...] = DEFAULT_TYPES) -> dict[str, int]:
    log = get_logger()
    out_dir = settings.path("raw") / "hapi_export"
    with httpx.Client(base_url=settings.fhir_server.base_url, timeout=120) as client:
        status_url = kick_off(client, types)
        log.info("bulk_export.started", status_url=status_url)
        counts = download(client, poll(client, status_url), out_dir)
    log.info("bulk_export.done", counts=counts, out_dir=str(out_dir))
    return counts
