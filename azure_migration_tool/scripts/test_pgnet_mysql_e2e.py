#!/usr/bin/env python3
"""E2E smoke: saved pgnet source/target connections, preflight, backup progress sample."""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.migration.mydumper_migration import (  # noqa: E402
    MydumperOptions,
    MysqlEndpoint,
    preflight,
    run_mysqldump,
)
from src.utils.mydumper_tools import ensure_legacy_mariadb_client_python  # noqa: E402

CONFIG = Path.home() / ".azure_migration_tool" / "saved_servers.json"
SRC_HOST = "pe-pgnet-mysql01"
TGT_HOST = "pgs-pgnet-qa-mysqldb-01.mysql.database.azure.com"
DB_NAME = "pgnet"


def _row_host(row: dict) -> str:
    return (row.get("server") or "").strip().split(",")[0].lower()


def _load_endpoint(host_key: str, *, azure: bool) -> MysqlEndpoint:
    data = json.loads(CONFIG.read_text(encoding="utf-8"))
    for row in data:
        if not isinstance(row, dict):
            continue
        host = _row_host(row)
        if host != host_key.lower():
            continue
        if azure and "database.azure.com" not in host:
            continue
        if not azure and "database.azure.com" in host:
            continue
        port = int(str(row.get("port") or "3306").split(",")[0])
        return MysqlEndpoint(
            host=host_key if not azure else host,
            port=port,
            user=(row.get("user") or "").strip(),
            password=row.get("password") or "",
            database=(row.get("database") or DB_NAME).strip(),
            use_ssl=azure or bool(row.get("use_ssl")),
        )
    raise SystemExit(f"No saved connection for {host_key} in {CONFIG}")


def main() -> int:
    if not CONFIG.is_file():
        print(f"FAIL: missing {CONFIG}")
        return 1
    src = _load_endpoint(SRC_HOST, azure=False)
    tgt = _load_endpoint(TGT_HOST, azure=True)

    ok, msg = ensure_legacy_mariadb_client_python(log=print)
    if not ok:
        print("FAIL:", msg)
        return 1

    ok, lines = preflight(src, tgt, MydumperOptions(), test_target=True)
    for line in lines:
        print(line)
    if not ok:
        print("FAIL: preflight")
        return 1

    err: list[str] = []

    def log(line: str) -> None:
        print(line)

    with tempfile.TemporaryDirectory(prefix="amt_pgnet_e2e_") as tmp:
        out = Path(tmp) / "backup"
        out.mkdir()
        dump = out / "dump.sql"
        done = threading.Event()

        def worker() -> None:
            try:
                run_mysqldump(src, out, MydumperOptions(), log)
            except Exception as e:
                err.append(str(e))
            finally:
                done.set()

        threading.Thread(target=worker, daemon=True).start()
        prev = -1
        for tick in range(7):
            time.sleep(10)
            size = dump.stat().st_size if dump.is_file() else 0
            print(f"PROGRESS {tick * 10}s dump.sql={size} bytes")
            if size > prev:
                prev = size
        if not done.is_set() and prev > 100_000:
            print("OK: backup still running but dump.sql is growing (not stuck)")
            done.wait(timeout=3600)
            return 0 if not err else 1
        done.wait(timeout=3600)
        if err:
            print("FAIL:", err[0])
            return 1
        if dump.is_file() and dump.stat().st_size > 500:
            print(f"OK: backup finished early size={dump.stat().st_size}")
            return 0
        print("FAIL: no meaningful dump output (stuck or auth failure)")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())