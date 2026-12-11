#!/usr/bin/env python3
"""Smoke-test Microsoft Entra connection to saved Azure MySQL flexible server."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.migration.mydumper_migration import MysqlEndpoint, test_mysql_endpoint  # noqa: E402

CONFIG = Path.home() / ".azure_migration_tool" / "saved_servers.json"
TGT_KEY = "mysql.database.azure.com"
DB_DEFAULT = "pgnet"


def _pick_azure_row(data: list) -> dict:
    for row in data:
        if not isinstance(row, dict):
            continue
        host = (row.get("server") or "").strip().split(",")[0].lower()
        if TGT_KEY in host:
            return row
    raise SystemExit(f"FAIL: no Azure MySQL profile in {CONFIG}")


def main() -> int:
    if not CONFIG.is_file():
        print(f"FAIL: missing {CONFIG}")
        return 1

    row = _pick_azure_row(json.loads(CONFIG.read_text(encoding="utf-8")))
    host = (row.get("server") or "").strip().split(",")[0]
    auth = (row.get("auth") or "entra_mfa").strip().lower()
    if auth == "sql":
        auth = "entra_mfa"
    port = int(str(row.get("port") or "3306").split(",")[0])
    user = (row.get("entra_user") or row.get("user") or "").strip()
    database = (row.get("database") or DB_DEFAULT).strip()

    if auth in ("entra_mfa", "azure_cli", "device_code") and (
        not user or user.lower() == "mysqladmin"
    ):
        import pymysql

        sql_pw = row.get("password") or ""
        sql_user = (row.get("user") or "mysqladmin").strip()
        if sql_pw:
            probe = pymysql.connect(
                host=host,
                port=port,
                user=sql_user,
                password=sql_pw,
                database="mysql",
                connect_timeout=30,
                charset="utf8mb4",
                ssl={"ssl": {}},
            )
            try:
                with probe.cursor() as cur:
                    cur.execute(
                        "SELECT user FROM mysql.user WHERE plugin='aad_auth' LIMIT 1"
                    )
                    stub_row = cur.fetchone()
            finally:
                probe.close()
            if stub_row and stub_row[0]:
                stub = str(stub_row[0])
                # Azure stores a truncated group name in mysql.user; try common completions.
                for candidate in (
                    stub,
                    stub + "utors",
                    stub + "ibutors",
                    "AZC_IT-66degrees-Sandbox-Contributors",
                ):
                    if candidate:
                        user = candidate
                        break

    ep = MysqlEndpoint(
        host=host,
        port=port,
        user=user,
        password=row.get("password") or "",
        database=database,
        use_ssl=True,
        auth=auth,
    )
    print(f"Host: {host}")
    print(f"Database: {database}")
    print(f"Auth: {auth}")
    print(f"User: {user or '(from Azure CLI / broker)'}")

    ok, msg = test_mysql_endpoint(ep, timeout=60)
    print(msg)
    if ok:
        print("CONNECTION_OK")
        return 0
    print("CONNECTION_FAIL")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())