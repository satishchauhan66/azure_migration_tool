# Author: Satish Chauhan
"""
Transactional replication setup: pre-flight (phase 1) and future idempotent configure steps.
No SQL Server / Agent / OS restarts.
"""

from __future__ import annotations

import socket
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    from src.migration.prerequisites_check import (
        _norm_auth,
        test_dest_server,
        test_sql_connection,
        test_src_sql_unc_light,
    )
except ImportError:
    from azure_migration_tool.src.migration.prerequisites_check import (
        _norm_auth,
        test_dest_server,
        test_sql_connection,
        test_src_sql_unc_light,
    )

LogFn = Callable[[str], None]

_PREFLIGHT_ODBC_TIMEOUT = 30
_TCP_TIMEOUT_SEC = 12


@dataclass
class TransactionReplicationConfig:
    """Standard row-shaped config (aligned with Prerequisites spreadsheet fields)."""

    label: str = ""
    src_server: str = ""
    src_db: str = ""
    src_auth: str = "windows"
    src_user: str = ""
    src_password: Optional[str] = None
    dest_server: str = ""
    dest_db: str = ""
    dest_auth: str = "entra_mfa"
    dest_user: str = ""
    dest_password: Optional[str] = None
    snapshot_unc_path: str = ""
    replication_tables: List[str] = field(default_factory=list)
    subscriber_sql_user: str = ""
    subscriber_sql_password: Optional[str] = None
    skip_unc_write_probe: bool = True
    azure_files_host: str = ""
    dest_managed_instance: bool = True

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "TransactionReplicationConfig":
        raw_tables = row.get("replication_tables") or row.get("tables") or ""
        if isinstance(raw_tables, str):
            tables = [t.strip() for t in raw_tables.replace(";", ",").split(",") if t.strip()]
        elif isinstance(raw_tables, list):
            tables = [str(t).strip() for t in raw_tables if str(t).strip()]
        else:
            tables = []
        unc = (
            str(row.get("snapshot_unc_path") or row.get("replication_snapshot_unc") or "").strip()
            or str(row.get("backup_unc_path") or row.get("local_backup_path") or "").strip()
        )
        return cls(
            label=str(row.get("row_label") or row.get("label") or "").strip(),
            src_server=str(row.get("src_server") or "").strip(),
            src_db=str(row.get("src_db") or "").strip(),
            src_auth=str(row.get("src_auth") or "windows").strip(),
            src_user=str(row.get("src_user") or "").strip(),
            src_password=row.get("src_password"),
            dest_server=str(row.get("dest_server") or "").strip(),
            dest_db=str(row.get("dest_db") or "").strip(),
            dest_auth=str(row.get("dest_auth") or "entra_mfa").strip(),
            dest_user=str(row.get("dest_user") or "").strip(),
            dest_password=row.get("dest_password"),
            snapshot_unc_path=unc,
            replication_tables=tables,
            subscriber_sql_user=str(row.get("subscriber_sql_user") or row.get("repl_subscriber_user") or "").strip(),
            subscriber_sql_password=row.get("subscriber_sql_password") or row.get("repl_subscriber_password"),
            skip_unc_write_probe=bool(row.get("skip_unc_probe") or row.get("_skip_unc_probe") or True),
            azure_files_host=str(row.get("azure_files_host") or "").strip(),
            dest_managed_instance=bool(row.get("dest_managed_instance") or row.get("target_managed_instance") or True),
        )


@dataclass
class TransactionReplicationPreflightResult:
    label: str
    passed: bool
    checks: Dict[str, Tuple[bool, str]] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)
    tables_missing_pk: List[str] = field(default_factory=list)
    logs: List[str] = field(default_factory=list)

    def summary_lines(self) -> List[str]:
        out = [f"=== {self.label} — pre-flight {'PASS' if self.passed else 'FAIL'} ==="]
        for name, (ok, detail) in self.checks.items():
            out.append(f"  [{'OK' if ok else 'FAIL'}] {name}: {detail}")
        for w in self.warnings:
            out.append(f"  [WARN] {w}")
        if self.tables_missing_pk:
            out.append(f"  Tables missing PRIMARY KEY: {', '.join(self.tables_missing_pk)}")
        return out


def _tcp_reachable(host: str, port: int, timeout: float = _TCP_TIMEOUT_SEC) -> Tuple[bool, str]:
    host = (host or "").strip()
    if not host:
        return False, "host is empty"
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, f"TCP {port} open on {host}"
    except OSError as ex:
        return False, f"TCP {port} to {host}: {ex}"[:400]


def _host_from_server_fqdn(server: str) -> str:
    s = (server or "").strip()
    if not s:
        return ""
    if "\\" in s:
        s = s.split("\\", 1)[0]
    if "," in s:
        s = s.split(",", 1)[0]
    return s.strip()


def _host_from_unc(unc: str) -> str:
    u = (unc or "").replace("/", "\\").strip()
    parts = [p for p in u.split("\\") if p]
    if len(parts) >= 2:
        return parts[0]
    return ""


def _connect_source(cfg: TransactionReplicationConfig, database: Optional[str], log: LogFn):
    import logging

    try:
        from src.utils.database import connect_to_database, pick_sql_driver
    except ImportError:
        from azure_migration_tool.src.utils.database import connect_to_database, pick_sql_driver

    temp_log = logging.getLogger("txn_repl_preflight")
    driver = pick_sql_driver(temp_log)
    db = (database if database is not None else cfg.src_db) or "master"
    auth_l = _norm_auth(cfg.src_auth)
    log(f"Source ODBC: {cfg.src_server} / {db} ({auth_l})")
    return connect_to_database(
        cfg.src_server,
        db,
        (cfg.src_user or "").strip(),
        driver,
        auth_l,
        cfg.src_password,
        timeout=_PREFLIGHT_ODBC_TIMEOUT,
        logger=temp_log,
    )


def _check_replication_installed(cfg: TransactionReplicationConfig, log: LogFn) -> Tuple[bool, str]:
    try:
        conn = _connect_source(cfg, "master", log)
        cur = conn.cursor()
        cur.execute("SELECT CAST(SERVERPROPERTY('IsReplicationInstalled') AS int)")
        row = cur.fetchone()
        val = int(row[0] or 0) if row else 0
        cur.close()
        conn.close()
        if val != 1:
            return (
                False,
                "Replication components are not installed on this SQL Server instance "
                "(IsReplicationInstalled != 1). Installing them requires a server reboot — "
                "this workflow does not install replication.",
            )
        return True, "IsReplicationInstalled = 1"
    except Exception as ex:
        return False, str(ex)[:400]


def _check_sql_agent_running(cfg: TransactionReplicationConfig, log: LogFn) -> Tuple[bool, str]:
    try:
        conn = _connect_source(cfg, "master", log)
        cur = conn.cursor()
        cur.execute(
            """
            SELECT servicename, status_desc
            FROM sys.dm_server_services
            WHERE servicename LIKE N'%SQL Server Agent%'
               OR servicename LIKE N'%SQLAgent%'
            """
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        if not rows:
            return (
                False,
                "Could not read SQL Server Agent status (sys.dm_server_services empty or denied). "
                "Ensure VIEW SERVER STATE and that you are on SQL Server 2016+.",
            )
        running = [r for r in rows if (r[1] or "").strip().lower() == "running"]
        if not running:
            names = ", ".join(f"{r[0]}={r[1]}" for r in rows)
            return False, f"SQL Server Agent is not running ({names})"
        return True, f"Agent running: {running[0][0]}"
    except Exception as ex:
        return False, str(ex)[:400]


def _check_table_primary_keys(
    cfg: TransactionReplicationConfig, log: LogFn
) -> Tuple[bool, str, List[str]]:
    tables = list(cfg.replication_tables)
    if not tables:
        return True, "No table list — skipped PK check (specify replication_tables to validate)", []

    missing: List[str] = []
    try:
        conn = _connect_source(cfg, cfg.src_db, log)
        cur = conn.cursor()
        for tbl in tables:
            schema, name = "dbo", tbl
            if "." in tbl:
                schema, name = tbl.split(".", 1)
            cur.execute(
                """
                SELECT 1
                FROM sys.tables t
                INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
                INNER JOIN sys.indexes i ON i.object_id = t.object_id AND i.is_primary_key = 1
                WHERE s.name = ? AND t.name = ?
                """,
                schema.strip(),
                name.strip(),
            )
            if not cur.fetchone():
                cur.execute(
                    """
                    SELECT 1 FROM sys.tables t
                    INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
                    WHERE s.name = ? AND t.name = ?
                    """,
                    schema.strip(),
                    name.strip(),
                )
                if not cur.fetchone():
                    missing.append(f"{schema}.{name} (table not found)")
                else:
                    missing.append(f"{schema}.{name}")
        cur.close()
        conn.close()
    except Exception as ex:
        return False, str(ex)[:400], missing

    if missing:
        return False, f"{len(missing)} table(s) lack a PRIMARY KEY", missing
    return True, f"All {len(tables)} table(s) have PRIMARY KEY", []


def _check_distribution_state(cfg: TransactionReplicationConfig, log: LogFn) -> Tuple[bool, str]:
    """Informational for idempotency; not a hard fail if absent."""
    try:
        conn = _connect_source(cfg, cfg.src_db, log)
        cur = conn.cursor()
        cur.execute("EXEC sp_helpdistributor")
        rows = cur.fetchmany(5)
        cur.close()
        conn.close()
        if rows:
            return True, "Distributor already configured (sp_helpdistributor returned data)"
        return True, "No distributor yet (will configure on full run)"
    except Exception as ex:
        msg = str(ex)[:300]
        if "does not exist" in msg.lower() or "15410" in msg:
            return True, "No distributor yet (sp_helpdistributor — not configured)"
        log(f"Note: distributor probe: {msg}")
        return True, f"Distributor probe skipped ({msg[:120]})"


def _warn_subscriber_auth(cfg: TransactionReplicationConfig) -> List[str]:
    warns: List[str] = []
    auth_l = _norm_auth(cfg.dest_auth)
    if auth_l in ("entra_mfa", "entra", "azure_ad"):
        warns.append(
            "Destination uses Entra MFA — Distribution Agent push subscriptions require a SQL login "
            "on the MI subscriber (set subscriber_sql_user / subscriber_sql_password for phases 2–5)."
        )
    if not (cfg.subscriber_sql_user or "").strip():
        warns.append("subscriber_sql_user is empty — full replication setup will fail until provided.")
    return warns


def run_transaction_replication_preflight(
    cfg: TransactionReplicationConfig,
    log: Optional[LogFn] = None,
) -> TransactionReplicationPreflightResult:
    _log = log or (lambda _m: None)
    lines: List[str] = []
    checks: Dict[str, Tuple[bool, str]] = {}
    warnings: List[str] = _warn_subscriber_auth(cfg)

    def inner(msg: str) -> None:
        lines.append(msg)
        _log(msg)

    label = (cfg.label or "").strip() or f"{cfg.src_db} → {cfg.dest_db} (transactional repl)"
    inner(f"=== Transaction replication pre-flight: {label} ===")
    inner("Non-destructive checks only (no publication or subscription changes).")

    ok, msg = test_sql_connection(
        "Source",
        cfg.src_server,
        cfg.src_db,
        cfg.src_auth,
        cfg.src_user,
        cfg.src_password,
        inner,
    )
    checks["source_sql"] = (ok, msg)
    if not ok:
        return TransactionReplicationPreflightResult(label, False, checks, warnings, [], lines)

    ok, msg, dest_warnings, _dest_exists = test_dest_server(
        cfg.dest_server,
        cfg.dest_db,
        cfg.dest_auth,
        cfg.dest_user,
        cfg.dest_password,
        inner,
    )
    checks["dest_sql"] = (ok, msg)
    warnings.extend(dest_warnings)

    mi_host = _host_from_server_fqdn(cfg.dest_server)
    ok, msg = _tcp_reachable(mi_host, 1433)
    checks["dest_tcp_1433"] = (ok, msg)
    inner(f"Network: {msg}")

    unc_host = (cfg.azure_files_host or "").strip() or _host_from_unc(cfg.snapshot_unc_path)
    if unc_host:
        ok, msg = _tcp_reachable(unc_host, 445)
        checks["snapshot_unc_tcp_445"] = (ok, msg)
        inner(f"UNC/SMB host: {msg}")
    else:
        checks["snapshot_unc_tcp_445"] = (True, "No snapshot UNC configured — skipped TCP 445")
        warnings.append("snapshot_unc_path not set — distribution snapshot folder must be configured for full run.")

    if cfg.snapshot_unc_path:
        unc_ok, unc_detail, unc_warns = test_src_sql_unc_light(
            cfg.src_server,
            cfg.src_auth,
            cfg.src_user,
            cfg.src_password,
            cfg.snapshot_unc_path,
            inner,
        )
        warnings.extend(unc_warns)
        checks["snapshot_unc_sql_visible"] = (
            bool(unc_ok),
            unc_detail if unc_ok is not None else "UNC not configured",
        )
    else:
        checks["snapshot_unc_sql_visible"] = (True, "Skipped (no UNC path)")

    ok, msg = _check_replication_installed(cfg, inner)
    checks["replication_installed"] = (ok, msg)

    ok, msg = _check_sql_agent_running(cfg, inner)
    checks["sql_agent_running"] = (ok, msg)

    ok, msg, missing_pk = _check_table_primary_keys(cfg, inner)
    checks["table_primary_keys"] = (ok, msg)

    ok_dist, msg_dist = _check_distribution_state(cfg, inner)
    checks["distribution_state"] = (ok_dist, msg_dist)

    hard_fail_keys = (
        "source_sql",
        "dest_sql",
        "dest_tcp_1433",
        "snapshot_unc_tcp_445",
        "snapshot_unc_sql_visible",
        "replication_installed",
        "sql_agent_running",
        "table_primary_keys",
    )
    passed = all(checks.get(k, (False, ""))[0] for k in hard_fail_keys)

    inner(f"Pre-flight result: {'PASS' if passed else 'FAIL'}")
    return TransactionReplicationPreflightResult(
        label=label,
        passed=passed,
        checks=checks,
        warnings=warnings,
        tables_missing_pk=missing_pk,
        logs=lines,
    )