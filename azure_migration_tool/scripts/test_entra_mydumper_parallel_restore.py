#!/usr/bin/env python3
"""Smoke: parallel Entra mydumper-folder restore into target testdb."""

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
    _is_mydumper_artifact_dir,
    run_myloader,
    test_mysql_endpoint,
)

CONFIG = Path.home() / ".azure_migration_tool" / "saved_servers.json"
TGT_KEY = "mysql.database.azure.com"
TARGET_DB = (sys.argv[1] if len(sys.argv) > 1 else "testdb").strip()
TABLE = "amt_e2e_probe"


def _pick_azure_mysql_row(data: list) -> dict:
    for row in data:
        if not isinstance(row, dict):
            continue
        host = (row.get("server") or "").strip().split(",")[0].lower()
        if TGT_KEY in host and (row.get("db_type") or "mysql").lower() in (
            "mysql",
            "mariadb",
        ):
            return row
    raise SystemExit(f"FAIL: no Azure MySQL profile in {CONFIG}")


def _target_endpoint(row: dict, *, database: str) -> MysqlEndpoint:
    host = (row.get("server") or "").strip().split(",")[0]
    auth = (row.get("auth") or "entra_mfa").strip().lower()
    if auth == "sql":
        auth = "entra_mfa"
    port = int(str(row.get("port") or "3306").split(",")[0])
    user = (row.get("entra_user") or row.get("user") or "").strip()
    if auth in ("entra_mfa", "azure_cli", "device_code"):
        from gui.utils.mysql_connection import resolve_mysql_entra_login_name

        user = resolve_mysql_entra_login_name(
            user,
            host,
            sql_admin_user=(row.get("user") or "mysqladmin").strip(),
            sql_admin_password=row.get("password") or "",
            port=port,
        )
    return MysqlEndpoint(
        host=host,
        port=port,
        user=user,
        password=row.get("password") or "",
        database=database,
        use_ssl=True,
        auth=auth,
    )


def _write_mydumper_fixture(dump_dir: Path, db_name: str) -> None:
    dump_dir.mkdir(parents=True, exist_ok=True)
    (dump_dir / "metadata").write_text("test fixture\n", encoding="utf-8")
    (dump_dir / f"{db_name}.{TABLE}-schema.sql").write_text(
        f"DROP TABLE IF EXISTS `{TABLE}`;\n"
        f"CREATE TABLE `{TABLE}` (`id` INT NOT NULL PRIMARY KEY, `note` VARCHAR(64));\n",
        encoding="utf-8",
    )
    (dump_dir / f"{db_name}.{TABLE}.sql").write_text(
        f"INSERT INTO `{TABLE}` (`id`, `note`) VALUES "
        "(1,'one'),(2,'two'),(3,'three');\n",
        encoding="utf-8",
    )


def _count_rows(ep: MysqlEndpoint) -> int:
    from src.migration.mydumper_migration import _pymysql_connect

    conn = _pymysql_connect(ep, log=None)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{TABLE}`")
            row = cur.fetchone()
            return int(row[0] if row else -1)
    finally:
        conn.close()


def _drop_table(ep: MysqlEndpoint) -> None:
    from src.migration.mydumper_migration import _pymysql_connect

    conn = _pymysql_connect(ep, log=None)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS `{TABLE}`")
    finally:
        conn.close()


def _test_rename_load(row: dict, host: str, tgt: MysqlEndpoint) -> bool:
    """Load pgnet-named dump files into testdb (database rename path)."""
    source_db = (row.get("database") or "pgnet").strip()
    if source_db.lower() == TARGET_DB.lower():
        print("SKIP: rename test (source db same as target)")
        return True

    _drop_table(tgt)
    with tempfile.TemporaryDirectory(prefix="amt_entra_rename_") as tmp:
        dump_dir = Path(tmp) / "dump"
        _write_mydumper_fixture(dump_dir, source_db)

        def log(line: str) -> None:
            print(line)

        try:
            run_myloader(
                tgt,
                dump_dir,
                MydumperOptions(threads=2),
                log,
                source_database=source_db,
            )
        except Exception as exc:
            print(f"FAIL: rename restore: {exc}")
            return False

    n = _count_rows(tgt)
    if n != 3:
        print(f"FAIL: rename path expected 3 rows, got {n}")
        return False
    print(f"OK: renamed load `{source_db}` -> `{TARGET_DB}` ({n} rows)")
    _drop_table(tgt)
    return True


def main() -> int:
    if not CONFIG.is_file():
        print(f"FAIL: missing {CONFIG}")
        return 1

    row = _pick_azure_mysql_row(json.loads(CONFIG.read_text(encoding="utf-8")))
    host = (row.get("server") or "").strip().split(",")[0]
    tgt = _target_endpoint(row, database=TARGET_DB)
    print(f"Target: {host} / `{TARGET_DB}` (auth={tgt.auth})")

    ok, msg = test_mysql_endpoint(tgt, timeout=90)
    print(msg)
    if not ok:
        print("FAIL: cannot connect to target database")
        return 1

    _drop_table(tgt)

    with tempfile.TemporaryDirectory(prefix="amt_entra_parallel_") as tmp:
        dump_dir = Path(tmp) / "dump"
        _write_mydumper_fixture(dump_dir, TARGET_DB)
        if not _is_mydumper_artifact_dir(dump_dir):
            print("FAIL: fixture is not a mydumper artifact dir")
            return 1

        def log(line: str) -> None:
            print(line)

        try:
            run_myloader(
                tgt,
                dump_dir,
                MydumperOptions(threads=2),
                log,
                source_database=TARGET_DB,
            )
        except Exception as exc:
            print(f"FAIL: restore raised: {exc}")
            return 1

    try:
        n = _count_rows(tgt)
    except Exception as exc:
        print(f"FAIL: count after restore: {exc}")
        return 1

    if n != 3:
        print(f"FAIL: expected 3 rows, got {n}")
        return 1

    print(f"OK: parallel Entra restore into `{TARGET_DB}` — {n} rows in `{TABLE}`")
    _drop_table(tgt)

    if not _test_rename_load(row, host, tgt):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())