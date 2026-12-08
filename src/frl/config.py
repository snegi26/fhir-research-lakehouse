"""Typed run configuration loaded from ``config/settings.yaml`` with environment overrides.

Any key can be overridden with ``FRL_<SECTION>__<KEY>`` (for example ``FRL_SYNTHEA__POPULATION=50``).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, fields, is_dataclass
from pathlib import Path
from typing import Any, TypeVar

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SETTINGS = REPO_ROOT / "config" / "settings.yaml"


@dataclass(frozen=True)
class SyntheaSettings:
    version: str
    jar_url: str
    jar_sha256: str
    international_repo: str
    international_commit: str
    location: str
    state: str
    population: int
    seed: int
    clinician_seed: int
    reference_date: str
    threads: int


@dataclass(frozen=True)
class PathSettings:
    vendor: str
    raw: str
    lakehouse: str
    state: str
    reports: str
    logs: str
    mlruns: str
    rdf: str


@dataclass(frozen=True)
class FhirServerSettings:
    base_url: str
    concurrency: int
    max_retries: int
    timeout_seconds: int


@dataclass(frozen=True)
class SparkSettings:
    driver_memory: str
    shuffle_partitions: int


@dataclass(frozen=True)
class DeidSettings:
    hmac_key_env: str
    date_shift_max_days: int
    top_code_age: int
    k_threshold: int
    quasi_identifiers: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RdfSettings:
    sample_patients: int


@dataclass(frozen=True)
class MlSettings:
    test_fraction: float
    random_state: int
    readmission_window_days: int
    threshold_strategy: str


@dataclass(frozen=True)
class Settings:
    synthea: SyntheaSettings
    paths: PathSettings
    fhir_server: FhirServerSettings
    spark: SparkSettings
    deid: DeidSettings
    rdf: RdfSettings
    ml: MlSettings

    def path(self, name: str) -> Path:
        """Absolute path for a key of the ``paths`` section."""
        value = getattr(self.paths, name)
        assert isinstance(value, str)
        p = Path(value)
        return p if p.is_absolute() else REPO_ROOT / p


T = TypeVar("T")


def _coerce(raw: str, target: Any) -> Any:
    if isinstance(target, bool):
        return raw.lower() in {"1", "true", "yes"}
    if isinstance(target, int):
        return int(raw)
    if isinstance(target, float):
        return float(raw)
    if isinstance(target, list):
        return [x.strip() for x in raw.split(",") if x.strip()]
    return raw


def _apply_env(data: dict[str, dict[str, Any]], env: dict[str, str]) -> None:
    for key, raw in env.items():
        if not key.startswith("FRL_") or "__" not in key:
            continue
        section, _, name = key[4:].lower().partition("__")
        if section in data and name in data[section]:
            data[section][name] = _coerce(raw, data[section][name])


def _build(cls: type[T], values: dict[str, Any]) -> T:
    assert is_dataclass(cls)
    kwargs = {f.name: values[f.name] for f in fields(cls) if f.name in values}
    return cls(**kwargs)


def load_settings(path: Path | None = None, env: dict[str, str] | None = None) -> Settings:
    """Load settings from YAML, then apply ``FRL_SECTION__KEY`` environment overrides."""
    with (path or Path(os.environ.get("FRL_SETTINGS", DEFAULT_SETTINGS))).open() as fh:
        data: dict[str, dict[str, Any]] = yaml.safe_load(fh)
    _apply_env(data, dict(os.environ) if env is None else env)
    return Settings(
        synthea=_build(SyntheaSettings, data["synthea"]),
        paths=_build(PathSettings, data["paths"]),
        fhir_server=_build(FhirServerSettings, data["fhir_server"]),
        spark=_build(SparkSettings, data["spark"]),
        deid=_build(DeidSettings, data["deid"]),
        rdf=_build(RdfSettings, data["rdf"]),
        ml=_build(MlSettings, data["ml"]),
    )
