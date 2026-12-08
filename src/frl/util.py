"""Small shared helpers: hashing, JSON IO, manifest access."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from frl.config import REPO_ROOT

MANIFEST_PATH = REPO_ROOT / "data" / "manifest.json"


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text())


def read_manifest() -> dict[str, Any]:
    if not MANIFEST_PATH.exists():
        return {}
    data: dict[str, Any] = read_json(MANIFEST_PATH)
    return data


def update_manifest(section: str, payload: Any) -> None:
    """Merge ``payload`` under ``section`` of ``data/manifest.json``."""
    manifest = read_manifest()
    manifest[section] = payload
    write_json(MANIFEST_PATH, manifest)
