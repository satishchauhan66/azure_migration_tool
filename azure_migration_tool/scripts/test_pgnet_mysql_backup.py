#!/usr/bin/env python3
"""Smoke-test logical backup against saved pe-pgnet-mysql01 / pgnet (no secrets printed)."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.migration.mydumper_migration import (  # noqa: E402
    MydumperOptions,
    MysqlEndpoint,
    run_mysqldump,
)
from src.utils.mydumper_tools import ensure_legacy_mariadb_client_python  # noqa: E402

CONFIG = Path.home() / ".azure_migration_tool" / "saved_servers.json"
HOST_KEY = "pe-pgnet-mysql01"
DB_NAME = "pgnet"


def _load_endpoint() -> MysqlEndpoint:
    data = json.loads(CONFIG.read_text(encoding="utf-8"))
    for row in data:
        if not isinstance(row, dict):
            continue
        if (row.get("server") or "").strip().lower() != HOST_KEY:
            continue
        if (row.get("database") or "").strip().lower() != DB_NAME:
            continue
        port = int(str(row.get("port") or "3306").split(",")[0])
        return MysqlEndpoint(
            host=HOST_KEY,
            port=port,
            user=(row.get("user") or "").strip(),
            password=row.get("password") or "",
            database=DB_NAME,
            use_ssl=False,
        )
    raise SystemExit(f"No saved connection for {HOST_KEY} / {DB_NAME} in {CONFIG}")


def main() -> int:
    ep = _load_endpoint()
    ok, msg = ensure_legacy_mariadb_client_python(log=print)
    if not ok:
        print("FAIL:", msg)
        return 1
    with tempfile.TemporaryDirectory(prefix="amt_pgnet_backup_test_") as tmp:
        out = Path(tmp) / "backup"
        out.mkdir()

        def log(line: str) -> None:
            print(line)

        run_mysqldump(ep, out, MydumperOptions(), log)
        dump = out / "dump.sql"
        if not dump.is_file():
            print("FAIL: dump.sql missing")
            return 1
        size = dump.stat().st_size
        print(f"OK: dump.sql size={size} bytes")
        return 0 if size > 500 else 1


if __name__ == "__main__":
    raise SystemExit(main())