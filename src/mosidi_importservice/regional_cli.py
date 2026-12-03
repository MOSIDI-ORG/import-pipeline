"""Explicit local entry point for the regional-statistics import path.

This entry point does not yet provide the full WFS/INKAR delivery.  Target
credentials are supplied only through the environment, never in the source
configuration or generated report.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
from typing import Any

from .postgres_store import PostgresStore
from .engine import ReportWriteFailure
from .municipality_reference import CSVGeographyCheckedStore
from .regional_pipeline import run_regional_sources
from .run_paths import RunPathError, make_run_id, resolve_run_path, validate_run_artifacts


class RegionalCLIError(Exception):
    """A safe, non-sensitive command-line configuration error."""


def _connection() -> Any:
    dsn = os.environ.get("MOSIDI_DATABASE_DSN")
    if not dsn:
        raise RegionalCLIError("MOSIDI_DATABASE_DSN is not set")
    try:
        import psycopg
    except ImportError as exc:
        raise RegionalCLIError("The PostgreSQL driver is not installed") from exc
    return psycopg.connect(dsn, connect_timeout=15)


def _configuration(path: Path, run_id: str | None = None) -> tuple[list[dict[str, Any]], CallableGuard]:
    if not path.is_absolute():
        raise RegionalCLIError("Configuration path must be absolute")
    run_id = make_run_id(run_id)
    with path.open("r", encoding="utf-8") as stream:
        data = json.load(stream)
    if not isinstance(data, dict) or not isinstance(data.get("sources"), list) or not data["sources"]:
        raise RegionalCLIError("Configuration must contain sources")
    if len(data["sources"]) > 100:
        raise RegionalCLIError("Too many sources in one run")
    directories = []
    for source in data["sources"]:
        if not isinstance(source, dict) or not isinstance(source.get("source"), dict):
            raise RegionalCLIError("Invalid source configuration")
        archive = Path(source["source"].get("path", ""))
        try:
            stage = resolve_run_path(source.get("stage_path", ""), run_id, "Stage")
        except RunPathError as exc:
            raise RegionalCLIError(str(exc)) from None
        if not archive.is_absolute() or not stage.parent.is_dir():
            raise RegionalCLIError("Source and stage paths must be absolute and the stage parent directory must exist")
        source["stage_path"] = str(stage)
        directories.append(stage.parent)
    return data["sources"], CallableGuard(directories)


class CallableGuard:
    """Enforce conservative local working-volume and Windows system reserves."""

    def __init__(self, directories: list[Path]) -> None:
        self._directories = tuple(directories)

    def __call__(self) -> None:
        if os.name == "nt" and shutil.disk_usage("C:\\").free < 12 * 1024**3:
            raise OSError("System disk reserve is too low")
        if os.name == "nt" and shutil.disk_usage("D:\\").free < 25 * 1024**3:
            raise OSError("HOME work disk reserve is too low")
        for directory in self._directories:
            if shutil.disk_usage(directory).free < 2 * 1024**3:
                raise OSError("Work disk reserve is too low")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Regional-statistics import into a configured MOSIDI database")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("provision", help="Explicitly create only the importer's ownership tables")
    run = sub.add_parser("run", help="Validate and import configured local regional-statistics ZIPs")
    run.add_argument("--config", required=True, type=Path)
    run.add_argument("--report", required=True, type=Path)
    run.add_argument("--run-id")
    args = parser.parse_args(argv)
    connection = None
    try:
        if args.command == "run":
            try:
                run_id = make_run_id(args.run_id)
                report_path = resolve_run_path(args.report, run_id, "Report")
                plans, guard = _configuration(args.config, run_id)
                validate_run_artifacts(args.config, report_path, plans)
            except RunPathError as exc:
                raise RegionalCLIError(str(exc)) from None
            guard()
        connection = _connection()
        store = PostgresStore(connection)
        if args.command == "provision":
            store.provision()
            print(json.dumps({"status": "ok", "operation": "provision"}))
            return 0
        checked_store = CSVGeographyCheckedStore(store, connection)
        report = run_regional_sources(plans, checked_store, guard, report_destination=report_path)
        success = all(row["status"] == "success" for row in report["sources"])
        print(json.dumps({"status": "ok" if success else "error", "report": str(report_path)}, ensure_ascii=False))
        return 0 if success else 1
    except ReportWriteFailure as exc:
        print(json.dumps({"status": "report_error", "error": str(exc), "sources": exc.report["sources"]}, ensure_ascii=False))
        return 3
    except Exception as exc:
        # Never print database connection strings, passwords, or foreign errors.
        detail = str(exc) if isinstance(exc, RegionalCLIError) else type(exc).__name__
        print(json.dumps({"status": "error", "error": detail}, ensure_ascii=False))
        return 2
    finally:
        if connection is not None:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
