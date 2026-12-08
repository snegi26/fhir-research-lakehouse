"""SQL on FHIR ViewDefinitions (JSON files in the repo's ``views/`` directory)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from frl.config import REPO_ROOT

VIEWS_DIR = REPO_ROOT / "views"


@dataclass(frozen=True)
class Column:
    name: str
    path: str
    fhir_type: str
    description: str


@dataclass(frozen=True)
class ViewSpec:
    name: str
    resource: str
    version: str
    description: str
    sha256: str
    json_text: str
    columns: tuple[Column, ...]
    where: tuple[str, ...]


def _columns(selects: list[dict[str, Any]], prefix: str = "") -> list[Column]:
    """Flatten column definitions from select/unionAll/forEach trees (first unionAll branch only)."""
    out: list[Column] = []
    for sel in selects:
        scope = prefix
        if "forEach" in sel or "forEachOrNull" in sel:
            scope = f"{prefix}{sel.get('forEach') or sel.get('forEachOrNull')}."
        for col in sel.get("column", []):
            out.append(Column(col["name"], scope + col["path"], col.get("type", "string"), col.get("description", "")))
        out += _columns(sel.get("select", []), scope)
        union = sel.get("unionAll", [])
        if union:
            first = _columns(union[:1], scope)
            others = {c.name: c for branch in union[1:] for c in _columns([branch], scope)}
            out += [
                Column(c.name, f"{c.path} | {others[c.name].path}", c.fhir_type, c.description)
                if c.name in others
                else c
                for c in first
            ]
    return out


def load_view(path: Path) -> ViewSpec:
    text = path.read_text()
    data = json.loads(text)
    return ViewSpec(
        name=data["name"],
        resource=data["resource"],
        version=data.get("version", "0"),
        description=data.get("description", ""),
        sha256=hashlib.sha256(text.encode()).hexdigest(),
        json_text=text,
        columns=tuple(_columns(data["select"])),
        where=tuple(w["path"] for w in data.get("where", [])),
    )


def load_views(views_dir: Path = VIEWS_DIR) -> list[ViewSpec]:
    return [load_view(p) for p in sorted(views_dir.glob("*.json"))]
