"""Shared fixtures. Server tests skip when HAPI is down; spark tests skip when tables are missing."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from frl.config import Settings, load_settings


@pytest.fixture(scope="session")
def settings() -> Settings:
    return load_settings()


@pytest.fixture(scope="session")
def fhir(settings: Settings) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=settings.fhir_server.base_url, timeout=120)
    try:
        resp = client.get("/Patient", params={"_summary": "count"})
        if resp.status_code != 200 or resp.json().get("total", 0) == 0:
            pytest.skip("HAPI server not loaded (run `make load`)")
    except httpx.TransportError:
        pytest.skip("HAPI server not reachable (run `make up`)")
    yield client
    client.close()


@pytest.fixture(scope="session")
def bundles_dir(settings: Settings) -> Path:
    path = settings.path("raw") / "bundles" / "fhir"
    if not any(path.glob("*.json")):
        pytest.skip("no generated bundles (run `make generate`)")
    return path


@pytest.fixture(scope="session")
def lakehouse_spark(settings: Settings) -> Iterator[Any]:
    """One Spark/Pathling session for all pipeline tests (Spark cannot restart in one process)."""
    from frl.spark import pathling_context, table_path

    if not (table_path(settings, "silver.patient_v") / "_delta_log").exists():
        pytest.skip("lakehouse not built (run `make transform`)")
    pc = pathling_context(settings)
    yield pc.spark
    pc.spark.stop()
