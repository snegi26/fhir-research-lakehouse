"""Command line entry point: ``frl <step>``. Each Makefile target calls one step."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable

from frl.config import Settings, load_settings
from frl.log import configure


def _generate(settings: Settings) -> int:
    from frl.generate import generate

    generate(settings)
    return 0


def _setup(settings: Settings) -> int:
    from frl.generate import ensure_synthea

    ensure_synthea(settings)
    return 0


def _load(settings: Settings) -> int:
    from frl.load_fhir import load_and_reconcile

    return 0 if load_and_reconcile(settings) else 1


def _bulk_export(settings: Settings) -> int:
    from frl.bulk_export import bulk_export

    bulk_export(settings)
    return 0


def _transform(settings: Settings) -> int:
    from frl.transform import run_transform

    return 0 if run_transform(settings) else 1


def _deid(settings: Settings) -> int:
    from frl.deid import run_deid

    return 0 if run_deid(settings) else 1


def _rdf(settings: Settings) -> int:
    from frl.rdf import run_rdf

    return 0 if run_rdf(settings) else 1


def _ml(settings: Settings) -> int:
    from frl.ml.train import run_ml

    run_ml(settings)
    return 0


def _report(settings: Settings) -> int:
    from frl.report import build_report

    build_report(settings)
    return 0


STEPS: dict[str, Callable[[Settings], int]] = {
    "setup": _setup,
    "generate": _generate,
    "load": _load,
    "bulk-export": _bulk_export,
    "transform": _transform,
    "deid": _deid,
    "rdf": _rdf,
    "ml": _ml,
    "report": _report,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="frl", description="fhir-research-lakehouse pipeline")
    parser.add_argument("step", choices=sorted(STEPS))
    args = parser.parse_args(argv)
    settings = load_settings()
    configure(settings.path("logs"), args.step)
    return STEPS[args.step](settings)


if __name__ == "__main__":
    sys.exit(main())
