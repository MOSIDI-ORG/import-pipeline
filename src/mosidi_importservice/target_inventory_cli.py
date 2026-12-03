"""Read-only source-level inventory command; no files are written."""
from __future__ import annotations

import argparse
import json

from .regional_cli import _connection
from .target_inventory import inspect_target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read target rows and optional ownership state in a bounded read-only transaction"
    )
    parser.add_argument("--source-id", required=True, help="Exact source value in dashboard_data_de")
    parser.add_argument(
        "--statement-timeout-ms", type=int, default=900_000,
        help="Per-statement timeout (1000..3600000 ms; default 900000)",
    )
    args = parser.parse_args(argv)
    result, code = inspect_target(args.source_id, _connection, args.statement_timeout_ms)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
