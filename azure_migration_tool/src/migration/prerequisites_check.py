# Author: Satish Chauhan
"""Quick prerequisite sanity (connectivity + storage auth only — no migration)."""

from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from datetime import datetime
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, TypeVar

from ..backup.blob_sql_probe import uploaded_sql_probe
from ..orchestration.job_spreadsheet import prerequisite_target_mi
from ..utils.redact_secrets import redact_sensitive_text

T = TypeVar("T")

ROW_PREREQ_TIMEOUT_SEC = 120
ROW_PREREQ_FAST_TIMEOUT_SEC = 50
_BLOB_SQL_PROBE_TIMEOUT_SEC = 90
_UNC_LIGHT_TIMEOUT_SEC = 10
_UNC_BACKUP_PROBE_TIMEOUT_SEC = 90

LogFn = Callable[[str], None]


@dataclass
class PrerequisiteRowResult:
    label: str
    src_ok: bool
    dest_ok: bool
    src_blob_ok: bool
    dest_blob_ok: Optional[bool]
    src_backup_ok: bool = True
    src_detail: str = ""
    dest_detail: str = ""
    src_backup_detail: str = ""
    dest_db_exists: bool = False
    src_blob_detail: str = ""
    dest_blob_detail: str = ""
    unc_ok: Optional[bool] = None
    unc_detail: str = ""
    warnings: List[str] = field(default_factory=list)
    logs: List[str] = field(default_factory=list)
    timeout_stage: str = ""

    def __post_init__(self) -> None:
        if self.unc_ok is False and not self.timeout_stage:
            detail = self.unc_detail or "Could not verify access"
            self.warnings = [
                f"Source UNC path: {detail} — backup may fail if SQL Server cannot write to the folder.",
                *(w for w in self.warnings if w != detail),
            ]

    @property
    def unc_status(self) -> str:
        if self.unc_ok is None or self.timeout_stage:
            return "—"
        if not self.unc_ok or (self.unc_detail or "").upper() == "WARN":
            return "WARN"
        return "OK"

    @property
    def blocked_step(self) -> str:
        if self.timeout_stage:
            return self.timeout_stage.partition(":")[0].removeprefix("Step ")
        if not self.src_ok or not self.src_backup_ok:
            return "1/3 Backup"
        if not self.src_blob_ok:
            return "2/3 Upload"
        if not self.dest_ok or not self.dest_blob_ok:
            return "3/3 Restore"
        return ""

    @property
    def passed(self) -> bool:
        return not self.blocked_step

    # Back-compat for older UI references
    @property
    def blob_ok(self) -> bool:
        return self.src_blob_ok and bool(self.dest_blob_ok)

    @property
    def blob_detail(self) -> str:
        return f"Src: {self.src_blob_detail} | Dest: {self.dest_blob_detail}"

    def summary_block_lines(self) -> List[str]:
        """Human-readable end-of-run summary for the prerequisites log panel."""
        if self.timeout_stage:
            return [f"OVERALL: FAIL ({self.label})", self.src_detail, "Run Quick check again before migration."]
        failures: List[str] = []
        if not self.src_ok:
            failures.append(f"1/3 Backup: source SQL connection — {self.src_detail or 'failed'}")
        elif not self.src_backup_ok:
            failures.append(
                f"1/3 Backup: BACKUP DATABASE permission — {self.src_backup_detail or 'denied'}"
            )
        if not self.src_blob_ok:
            failures.append(f"2/3 Upload: workstation → Blob — {self.src_blob_detail or 'failed'}")
        if not self.dest_ok:
            failures.append(f"3/3 Restore: destination SQL connection — {self.dest_detail or 'failed'}")
        if self.dest_blob_ok is False:
            failures.append(f"3/3 Restore: destination SQL → Blob — {self.dest_blob_detail or 'failed'}")

        lines: List[str] = ["", "--- Quick check result ---"]
        overall = "PASS" if self.passed else "FAIL"
        lines.append(f"OVERALL: {overall}  ({self.label})")

        if failures:
            lines.append("")
            lines.append("Failed (migration blocked until fixed):")
            for item in failures:
                lines.append(f"  • {item}")
            if self.dest_blob_ok is None:
                lines.append(f"Skipped: restore read test — {self.dest_blob_detail}")
        else:
            lines.append("")
            lines.append("Required checks: all passed.")

        if self.warnings:
            lines.append("")
            lines.append("Warnings (review before migrate):")
            seen: set[str] = set()
            for w in self.warnings:
                w = (w or "").strip()
                if not w or w in seen:
                    continue
                seen.add(w)
                lines.append(f"  • {w}")

        if self.dest_db_exists and self.dest_ok:
            lines.append("")
            lines.append(
                "Note: destination database already exists — restore may require drop confirmation."
            )

        if not self.passed:
            lines.append("")
            lines.append(
                "Next step: fix each failed item above, then run Quick check again "
                "before Start migration."
            )

        lines.append("--- end result ---")
        return lines


def _norm_auth(auth: Optional[str]) -> str:
    return (auth or "windows").strip().lower() or "windows"


def _norm_blob_mode(mode: Optional[str]) -> str:
    m = (mode or "connection_string").strip().lower()
    if m in ("mi", "managed_identity", "managed identity"):
        return "managed_identity"
    return "connection_string"


def _blob_fields(row: Dict[str, Any]) -> Dict[str, str]:
    return {
        "blob_auth_mode": str(row.get("blob_auth_mode") or "connection_string"),
        "blob_connection_string": str(row.get("blob_connection_string") or ""),
        "blob_account_url": str(row.get("blob_account_url") or ""),
        "blob_container": str(row.get("blob_container") or ""),
    }


_QUICK_ODBC_TIMEOUT = 20


def _run_with_timeout(seconds: float, fn: Callable[..., T], *args: Any, **kwargs: Any) -> Optional[T]:
    ex = ThreadPoolExecutor(max_workers=1)
    try:
        return ex.submit(fn, *args, **kwargs).result(timeout=seconds)
    except FuturesTimeoutError:
        return None
    finally:
        # A context manager would wait for the timed-out ODBC call on exit.
        ex.shutdown(wait=False, cancel_futures=True)


def _unc_path_candidates(raw_path: str) -> List[str]:
    """UNC path and parent folders down to \\\\server\\share."""
    norm = os.path.normpath(os.path.expanduser((raw_path or "").strip()))
    if not norm:
        return []
    seen: set[str] = set()
    out: List[str] = []
    cur = norm
    while cur and cur not in seen:
        seen.add(cur)
        out.append(cur)
        if not (cur.startswith("\\\\") or cur.startswith("//")):
            parent = os.path.dirname(cur)
            if parent == cur:
                break
            cur = parent
            continue
        parts = cur.replace("/", "\\").split("\\")
        # ['', '', 'server', 'share', ...]
        if len(parts) <= 4:
            break
        cur = "\\".join(parts[:-1])
    return out


def test_sql_connection(
    role: str,
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    log: LogFn,
) -> tuple[bool, str]:
    """Lightweight ODBC ping (SELECT 1) — not a migration or backup."""
    server = (server or "").strip()
    database = (database or "").strip()
    if not server or not database:
        return False, f"{role}: server or database is empty"

    auth_l = _norm_auth(auth)
    if auth_l == "entra_mfa" and not (user or "").strip():
        return False, f"{role}: UPN required for Entra MFA"
    if auth_l == "sql" and (not user or not password):
        return False, f"{role}: SQL login and password required"

    try:
        import pyodbc
        from ..utils.database import build_conn_str, connect_to_database, pick_sql_driver
    except ImportError:
        from src.utils.database import build_conn_str, connect_to_database, pick_sql_driver

    import logging

    temp_log = logging.getLogger("prereq_sql")
    driver = pick_sql_driver(temp_log)
    log(f"{role}: quick connect {server} / {database} ({auth_l})...")
    try:
        if auth_l == "entra_mfa":
            conn = connect_to_database(
                server,
                database,
                user.strip(),
                driver,
                auth_l,
                None,
                timeout=_QUICK_ODBC_TIMEOUT,
                logger=temp_log,
            )
        else:
            conn_str = build_conn_str(server, database, user or "", driver, auth_l, password)
            conn = pyodbc.connect(conn_str, timeout=_QUICK_ODBC_TIMEOUT)
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetchone()
        cur.execute("SELECT DB_NAME(), SUSER_SNAME()")
        row = cur.fetchone()
        cur.close()
        conn.close()
        return True, f"OK: {row[0]}, login={row[1]}"
    except Exception as ex:
        return False, str(ex)[:400]


def test_src_backup_database_permission(
    role: str,
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    log: LogFn,
) -> tuple[bool, str]:
    """Verify the connected login can BACKUP DATABASE (same check migration backup needs)."""
    server = (server or "").strip()
    database = (database or "").strip()
    if not server or not database:
        return False, f"{role}: server or database is empty"

    auth_l = _norm_auth(auth)
    if auth_l == "entra_mfa" and not (user or "").strip():
        return False, f"{role}: UPN required for Entra MFA"
    if auth_l == "sql" and (not user or not password):
        return False, f"{role}: SQL login and password required"

    try:
        import pyodbc
        from ..utils.database import build_conn_str, connect_to_database, pick_sql_driver
    except ImportError:
        from src.utils.database import build_conn_str, connect_to_database, pick_sql_driver

    import logging

    temp_log = logging.getLogger("prereq_backup_perm")
    driver = pick_sql_driver(temp_log)
    log(f"{role}: BACKUP DATABASE permission on {server} / {database} ({auth_l})...")
    sql = """
        SELECT
            SUSER_SNAME() AS login_name,
            CAST(CASE
                WHEN IS_SRVROLEMEMBER('sysadmin') = 1 THEN 1
                WHEN IS_MEMBER('db_owner') = 1 THEN 1
                WHEN HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'BACKUP DATABASE') = 1 THEN 1
                ELSE 0
            END AS int) AS can_backup
    """
    try:
        if auth_l == "entra_mfa":
            conn = connect_to_database(
                server,
                database,
                user.strip(),
                driver,
                auth_l,
                None,
                timeout=_QUICK_ODBC_TIMEOUT,
                logger=temp_log,
            )
        else:
            conn_str = build_conn_str(server, database, user or "", driver, auth_l, password)
            conn = pyodbc.connect(conn_str, timeout=_QUICK_ODBC_TIMEOUT)
        cur = conn.cursor()
        cur.execute(sql)
        row = cur.fetchone()
        cur.close()
        conn.close()
        if not row:
            return False, "Could not evaluate BACKUP DATABASE permission"
        login_name = (row[0] or "").strip() or "?"
        if int(row[1] or 0) != 1:
            return (
                False,
                f"BACKUP DATABASE denied for login '{login_name}' on [{database}] "
                f"(needs sysadmin, db_owner, db_backupoperator, or explicit BACKUP DATABASE grant).",
            )
        return True, f"BACKUP DATABASE allowed for {login_name}"
    except Exception as ex:
        return False, str(ex)[:400]


def test_dest_server(
    server: str,
    dest_db: str,
    auth: str,
    user: str,
    password: Optional[str],
    log: LogFn,
) -> tuple[bool, str, List[str], bool]:
    """Destination: server must be reachable (master). Target DB may not exist yet."""
    warnings: List[str] = []
    dest_exists = False
    if not (server or "").strip():
        return False, "Destination server is empty", warnings, False

    auth_l = _norm_auth(auth)
    if auth_l == "entra_mfa" and not (user or "").strip():
        return False, "UPN/email required for Entra MFA on destination", warnings, False

    try:
        import pyodbc
        from ..utils.database import build_conn_str, connect_to_database, pick_sql_driver
    except ImportError:
        from src.utils.database import build_conn_str, connect_to_database, pick_sql_driver

    import logging

    temp_log = logging.getLogger("prereq_dest")
    driver = pick_sql_driver(temp_log)
    log(f"Destination: connecting to server {server} (master)...")
    try:
        if auth_l == "entra_mfa":
            conn = connect_to_database(
                server.strip(),
                "master",
                user.strip(),
                driver,
                auth_l,
                None,
                timeout=_QUICK_ODBC_TIMEOUT,
                logger=temp_log,
            )
        else:
            conn_str = build_conn_str(server.strip(), "master", user or "", driver, auth_l, password)
            conn = pyodbc.connect(conn_str, timeout=_QUICK_ODBC_TIMEOUT)
        cur = conn.cursor()
        cur.execute("SELECT @@VERSION")
        ver = (cur.fetchone()[0] or "")[:80]
        db_name = (dest_db or "").strip()
        if db_name:
            cur.execute("SELECT database_id FROM sys.databases WHERE name = ?", db_name)
            row = cur.fetchone()
            if row:
                dest_exists = True
                msg = f"Server OK. Database '{db_name}' already exists on destination."
                warnings.append(f"Destination database '{db_name}' already exists (migration may overwrite or skip).")
                log(f"[WARN] {msg}")
            else:
                msg = f"Server OK. Database '{db_name}' not present yet (OK for new migration)."
                log(msg)
        else:
            msg = f"Server reachable on master | {ver}..."
            log(msg)
        cur.close()
        conn.close()
        return True, msg, warnings, dest_exists
    except Exception as ex:
        return False, str(ex)[:400], warnings, False


def test_blob_container_quick(row: Dict[str, Any], log: LogFn) -> tuple[bool, str]:
    """Container metadata only from this PC — no upload, restore, or SQL RESTORE."""
    bf = _blob_fields(row)
    container = (bf["blob_container"] or "").strip()
    if not container:
        return False, "Blob container not configured"
    try:
        from ..backup.local_backup_and_upload import _get_tool_blob_service_client
    except ImportError:
        from src.backup.local_backup_and_upload import _get_tool_blob_service_client

    log("Storage: quick container auth check (no data movement)...")
    try:
        client = _get_tool_blob_service_client(
            blob_auth_mode=_norm_blob_mode(bf["blob_auth_mode"]),
            blob_connection_string=bf["blob_connection_string"],
            blob_account_url=bf["blob_account_url"],
            container=container,
            log=log,
            verbose_log=False,
        )
        cc = client.get_container_client(container)
        props = cc.get_container_properties()
        lm = props.get("last_modified")
        return True, f"Container '{container}' reachable (last_modified={lm})"
    except Exception as ex:
        return False, str(ex)[:400]


def _backup_dir_from_path(raw_path: str) -> str:
    norm = os.path.normpath(os.path.expanduser((raw_path or "").strip()))
    if norm.lower().endswith(".bak"):
        return os.path.dirname(norm)
    return norm


def _bracket_db_name(name: str) -> str:
    n = (name or "").strip()
    return n.replace("]", "]]")


def _sql_path_is_backup_file(
    server: str,
    auth: str,
    user: str,
    password: Optional[str],
    file_path: str,
) -> bool:
    try:
        from ..utils.database import connect_to_database, pick_sql_driver
    except ImportError:
        from src.utils.database import connect_to_database, pick_sql_driver

    import logging

    temp_log = logging.getLogger("prereq_unc_poll")
    driver = pick_sql_driver(temp_log)
    auth_l = _norm_auth(auth)
    conn = connect_to_database(
        server.strip(),
        "master",
        (user or "").strip(),
        driver,
        auth_l,
        password,
        timeout=_QUICK_ODBC_TIMEOUT,
        logger=temp_log,
    )
    cur = conn.cursor()
    cur.execute("IF OBJECT_ID('tempdb..#f') IS NOT NULL DROP TABLE #f")
    cur.execute("CREATE TABLE #f (FileExists int, FileIsDirectory int, ParentExists int)")
    cur.execute("INSERT #f EXEC master.dbo.xp_fileexist ?", file_path)
    cur.execute("SELECT FileExists, FileIsDirectory FROM #f")
    fr = cur.fetchone()
    cur.execute("IF OBJECT_ID('tempdb..#f') IS NOT NULL DROP TABLE #f")
    cur.close()
    conn.close()
    return bool(fr and int(fr[0]) == 1 and int(fr[1]) == 0)


def test_src_sql_unc_light(
    server: str,
    auth: str,
    user: str,
    password: Optional[str],
    unc_path: str,
    log: LogFn,
) -> tuple[Optional[bool], str, List[str]]:
    """Fast UNC check: SQL can see the folder (no BACKUP probe)."""
    raw = (unc_path or "").strip()
    if not raw:
        return None, "Not configured", []
    if not (server or "").strip():
        return False, "Source server empty", ["UNC set but source server missing"]
    folder = _backup_dir_from_path(raw)
    log(f"Fast UNC check (no backup): {folder}")
    warnings = ["UNC backup write probe skipped (fast check)."]
    try:
        try:
            from ..utils.database import connect_to_database, pick_sql_driver
        except ImportError:
            from src.utils.database import connect_to_database, pick_sql_driver

        import logging

        temp_log = logging.getLogger("prereq_unc_light")
        driver = pick_sql_driver(temp_log)
        conn = connect_to_database(
            server.strip(),
            "master",
            (user or "").strip(),
            driver,
            _norm_auth(auth),
            password,
            timeout=_QUICK_ODBC_TIMEOUT,
            logger=temp_log,
        )
        cur = conn.cursor()
        cur.execute("IF OBJECT_ID('tempdb..#f') IS NOT NULL DROP TABLE #f")
        cur.execute("CREATE TABLE #f (FileExists int, FileIsDirectory int, ParentExists int)")
        cur.execute("INSERT #f EXEC master.dbo.xp_fileexist ?", folder)
        cur.execute("SELECT FileExists, FileIsDirectory, ParentExists FROM #f")
        fr = cur.fetchone()
        cur.close()
        conn.close()
        if fr and int(fr[1] or 0) == 1:
            return True, "Folder reachable by SQL (no write probe)", warnings
        return False, "SQL cannot see UNC folder/path", warnings
    except Exception as ex:
        return False, str(ex)[:400], warnings


def test_src_sql_unc(
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    unc_path: str,
    log: LogFn,
) -> tuple[Optional[bool], str, List[str]]:
    """Start COPY_ONLY backup to UNC; cancel as soon as SQL sees the .bak file (write confirmed)."""
    raw = (unc_path or "").strip()
    if not raw:
        return None, "Not configured", []
    if not (server or "").strip():
        return False, "Source server empty", ["UNC set but source server missing"]
    db = (database or "").strip()
    if not db:
        return False, "Source database required", ["Set source database for UNC backup probe"]

    folder = _backup_dir_from_path(raw)
    warnings: List[str] = []
    log(f"Source SQL → UNC backup probe: {folder}")

    try:
        os.makedirs(folder, exist_ok=True)
        log("Ensured backup folder from this PC (when visible).")
    except OSError as ex:
        log(f"Note: could not create folder from PC ({ex}); SQL Server will attempt backup anyway.")

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_db = re.sub(r"[^A-Za-z0-9._-]+", "_", db)[:64]
    probe_bak = os.path.join(folder, f"_amt_unc_probe_{safe_db}_{ts}.bak")

    def _backup_probe() -> tuple[bool, str]:
        cancel_ev = threading.Event()
        holder: Dict[str, Any] = {"conn": None, "err": None}

        def _poll_and_cancel() -> None:
            until = time.monotonic() + _UNC_BACKUP_PROBE_TIMEOUT_SEC
            while time.monotonic() < until and not cancel_ev.is_set():
                try:
                    if _sql_path_is_backup_file(server, auth, user, password, probe_bak):
                        log("Probe .bak visible to SQL — canceling BACKUP.")
                        cancel_ev.set()
                        conn = holder.get("conn")
                        if conn is not None:
                            try:
                                conn.cancel()
                            except Exception:
                                pass
                        return
                except Exception:
                    pass
                time.sleep(0.4)

        def _run_backup() -> None:
            try:
                try:
                    from ..utils.database import connect_to_database, pick_sql_driver
                except ImportError:
                    from src.utils.database import connect_to_database, pick_sql_driver

                import logging

                temp_log = logging.getLogger("prereq_unc_backup")
                driver = pick_sql_driver(temp_log)
                auth_l = _norm_auth(auth)
                conn = connect_to_database(
                    server.strip(),
                    db,
                    (user or "").strip(),
                    driver,
                    auth_l,
                    password,
                    timeout=_QUICK_ODBC_TIMEOUT,
                    logger=temp_log,
                )
                conn.autocommit = True
                holder["conn"] = conn
                cur = conn.cursor()
                disk_literal = probe_bak.replace("'", "''")
                db_br = _bracket_db_name(db)
                sql = (
                    f"BACKUP DATABASE [{db_br}] TO DISK = N'{disk_literal}' "
                    f"WITH INIT, COPY_ONLY, CHECKSUM, STATS = 5"
                )
                log(f"Starting probe BACKUP (cancel when file appears): {probe_bak}")
                try:
                    cur.execute(sql)
                    while cur.nextset():
                        pass
                except Exception as ex:
                    holder["err"] = ex
                finally:
                    try:
                        cur.close()
                    except Exception:
                        pass
                    try:
                        conn.close()
                    except Exception:
                        pass
            except Exception as ex:
                holder["err"] = ex

        poll_t = threading.Thread(target=_poll_and_cancel, daemon=True)
        backup_t = threading.Thread(target=_run_backup, daemon=True)
        poll_t.start()
        backup_t.start()
        backup_t.join(timeout=_UNC_BACKUP_PROBE_TIMEOUT_SEC + 5)
        cancel_ev.set()

        if _sql_path_is_backup_file(server, auth, user, password, probe_bak):
            log("UNC write confirmed (probe .bak on share).")
            return True, "Write confirmed (backup canceled)"

        err = holder.get("err")
        if err is not None:
            msg = str(err)[:400]
            if _sql_path_is_backup_file(server, auth, user, password, probe_bak):
                return True, "Write confirmed (backup canceled)"
            return False, msg
        return False, "No probe .bak on UNC before timeout"

    outcome = _run_with_timeout(_UNC_BACKUP_PROBE_TIMEOUT_SEC, _backup_probe)
    if outcome is None:
        return False, "UNC backup probe timed out", [f"Timed out after {_UNC_BACKUP_PROBE_TIMEOUT_SEC}s"]
    ok, detail = outcome
    if not ok:
        return False, detail, [detail]

    try:
        if os.path.isfile(probe_bak):
            os.remove(probe_bak)
            log("Removed probe .bak from share.")
    except OSError as ex:
        warnings.append(f"Probe backup succeeded but could not delete {probe_bak}: {ex}")
        log(f"[WARN] {warnings[-1]}")
        return True, "WARN", warnings

    return True, detail, warnings


def test_sql_blob_access(
    role: str,
    server: str,
    auth: str,
    user: str,
    password: Optional[str],
    row: Dict[str, Any],
    blob_path: str,
    *,
    target_managed_instance: bool = False,
    log: LogFn,
) -> tuple[bool, str]:
    try:
        from ..restore.restore_from_blob import run_test_blob_headeronly_via_sql_odbc
    except ImportError:
        from src.restore.restore_from_blob import run_test_blob_headeronly_via_sql_odbc

    bf = _blob_fields(row)

    def cb(msg: str) -> None:
        log(f"  {role}: {msg}")

    result = run_test_blob_headeronly_via_sql_odbc(
        server=server,
        auth=_norm_auth(auth),
        user=user,
        password=password,
        blob_connection_string=bf["blob_connection_string"],
        container=bf["blob_container"],
        blob_path=blob_path,
        log_callback=cb,
        target_managed_instance=target_managed_instance,
        blob_auth_mode=_norm_blob_mode(bf["blob_auth_mode"]),
        storage_account_url=bf["blob_account_url"],
        synthetic_probe=True,
    )
    if result.get("status") == "probe_read":
        return True, f"{role} SQL read the temporary Blob probe."
    err = (result.get("error") or result.get("message") or "SQL blob test failed").strip()
    hint = (
        "Check the SQL host's DNS, private endpoint, storage firewall and SAS or identity read access."
    )
    return False, f"{server}: {err[:400]} — {hint}"


def test_dest_sql_blob(row: Dict[str, Any], log: LogFn, probe_path: str) -> tuple[bool, str]:
    """Destination SQL must open this run's probe via the restore credential."""
    def _headeronly() -> tuple[bool, str]:
        return test_sql_blob_access(
            "Destination",
            str(row.get("dest_server") or ""),
            str(row.get("dest_auth") or "entra_mfa"),
            str(row.get("dest_user") or ""),
            row.get("dest_password"),
            row,
            probe_path,
            target_managed_instance=prerequisite_target_mi(row),
            log=log,
        )

    out = _run_with_timeout(_BLOB_SQL_PROBE_TIMEOUT_SEC, _headeronly)
    if out is None:
        return False, f"Timed out after {_BLOB_SQL_PROBE_TIMEOUT_SEC}s (dest SQL→blob)"
    return out


def run_row_prerequisites_bounded(
    row: Dict[str, Any],
    log: Optional[LogFn] = None,
    *,
    timeout_sec: int = ROW_PREREQ_TIMEOUT_SEC,
) -> PrerequisiteRowResult:
    """Run row checks with a hard wall-clock timeout so the UI does not hang."""
    stage = "starting"
    expired = threading.Event()

    def track(msg: str) -> None:
        nonlocal stage
        if msg.startswith("Step "):
            if expired.is_set():
                raise TimeoutError("Prerequisite check expired")
            stage = msg
        if log:
            log(msg)

    out = _run_with_timeout(timeout_sec, run_row_prerequisites, row, track)
    if out is not None:
        return out
    expired.set()
    label = (
        str(row.get("row_label") or row.get("label") or "").strip()
        or f"{row.get('src_db', '?')} → {row.get('dest_db', '?')}"
    )
    msg = f"Prerequisite check timed out after {timeout_sec}s during {stage}"
    result = PrerequisiteRowResult(
        label=label,
        src_ok=False,
        dest_ok=False,
        src_blob_ok=False,
        dest_blob_ok=False,
        src_backup_ok=False,
        src_detail=msg,
        dest_detail=msg,
        src_backup_detail=msg,
        src_blob_detail=msg,
        dest_blob_detail=msg,
        unc_ok=False,
        unc_detail=msg,
        warnings=[msg],
        timeout_stage=stage,
    )
    result.logs.extend(result.summary_block_lines())
    return result


def merge_row_with_defaults(row: Dict[str, Any], defaults: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(defaults)
    for k, v in row.items():
        if v is not None and str(v).strip():
            out[k] = v
    return out


def run_row_prerequisites(row: Dict[str, Any], log: Optional[LogFn] = None) -> PrerequisiteRowResult:
    _log = log or (lambda _m: None)
    label = (
        str(row.get("row_label") or row.get("label") or "").strip()
        or f"{row.get('src_db', '?')} → {row.get('dest_db', '?')}"
    )
    lines: List[str] = []
    warnings: List[str] = []

    def inner(msg: str) -> None:
        lines.append(msg)
        _log(msg)

    inner(f"=== {label} ===")
    inner("Step 1/3 Backup: source SQL and BACKUP DATABASE permission")
    skip_unc = bool(row.get("_skip_unc_probe") or row.get("skip_unc_probe"))

    src_ok, src_msg = test_sql_connection(
        "Source",
        str(row.get("src_server") or ""),
        str(row.get("src_db") or ""),
        str(row.get("src_auth") or "windows"),
        str(row.get("src_user") or ""),
        row.get("src_password"),
        inner,
    )

    src_backup_ok = True
    src_backup_msg = "Not checked (source connection failed)"
    if src_ok:
        src_backup_ok, src_backup_msg = test_src_backup_database_permission(
            "Source",
            str(row.get("src_server") or ""),
            str(row.get("src_db") or ""),
            str(row.get("src_auth") or "windows"),
            str(row.get("src_user") or ""),
            row.get("src_password"),
            inner,
        )
        if not src_backup_ok:
            warnings.append(src_backup_msg)

    inner("Step 1/3 Backup: UNC folder")
    backup_path = (
        str(row.get("backup_unc_path") or row.get("local_backup_path") or row.get("backup_path") or "").strip()
    )
    unc_args = dict(
        server=str(row.get("src_server") or ""),
        auth=str(row.get("src_auth") or "windows"),
        user=str(row.get("src_user") or ""),
        password=row.get("src_password"),
        unc_path=backup_path,
        log=inner,
    )
    try:
        if skip_unc:
            inner("Fast check: skipping UNC BACKUP write probe.")
            outcome = _run_with_timeout(_UNC_LIGHT_TIMEOUT_SEC, test_src_sql_unc_light, **unc_args)
            if outcome is None:
                raise TimeoutError("UNC folder check timed out")
            unc_ok, unc_detail, unc_warnings = outcome
        else:
            unc_ok, unc_detail, unc_warnings = test_src_sql_unc(
                database=str(row.get("src_db") or ""), **unc_args
            )
        warnings.extend(unc_warnings)
    except Exception as ex:
        # UNC is advisory; still run the required upload and restore checks.
        unc_ok, unc_detail = False, redact_sensitive_text(str(ex))[:400]

    inner("Step 3/3 Restore: destination SQL connection")
    dest_ok, dest_msg, dest_warnings, dest_db_exists = test_dest_server(
        str(row.get("dest_server") or ""),
        str(row.get("dest_db") or ""),
        str(row.get("dest_auth") or "entra_mfa"),
        str(row.get("dest_user") or ""),
        row.get("dest_password"),
        inner,
    )
    warnings.extend(dest_warnings)

    inner("Step 2/3 Upload: workstation → Blob")
    src_blob_ok = False
    dest_blob_ok = None
    dest_blob_msg = "Probe upload failed"
    fields = _blob_fields(row)
    fields["blob_auth_mode"] = _norm_blob_mode(fields["blob_auth_mode"])
    try:
        with uploaded_sql_probe(fields, inner) as probe:
            src_blob_ok, src_blob_msg = True, "Temporary probe uploaded"
            inner("Step 3/3 Restore: destination SQL → Blob")
            if dest_ok:
                dest_blob_ok, dest_blob_msg = test_dest_sql_blob(row, inner, probe)
                inner(dest_blob_msg)
            else:
                dest_blob_msg = "Destination SQL connection failed"
    except Exception as ex:
        error = redact_sensitive_text(str(ex))[:400]
        if src_blob_ok:
            dest_blob_ok, dest_blob_msg = False, error
        else:
            src_blob_msg = error

    result = PrerequisiteRowResult(
        label=label,
        src_ok=src_ok,
        dest_ok=dest_ok,
        src_blob_ok=src_blob_ok,
        dest_blob_ok=dest_blob_ok,
        src_backup_ok=src_backup_ok,
        src_detail=src_msg,
        dest_detail=dest_msg,
        src_backup_detail=src_backup_msg,
        dest_db_exists=dest_db_exists,
        src_blob_detail=src_blob_msg,
        dest_blob_detail=dest_blob_msg,
        unc_ok=unc_ok,
        unc_detail=unc_detail,
        warnings=warnings,
        logs=lines,
    )
    for line in result.summary_block_lines():
        inner(line)

    result.logs = lines
    return result


def run_workstation_baseline(log: Optional[LogFn] = None) -> List[tuple[str, bool, str]]:
    """Client tools: ODBC, driver, pyodbc, AzCopy (non-blocking warnings)."""
    _log = log or (lambda _m: None)
    items: List[tuple[str, bool, str]] = []
    try:
        from .bcp_preflight import (
            _check_bcp,
            _check_msal_for_mfa,
            _check_odbc_driver,
            _check_pyodbc,
        )
    except ImportError:
        from src.migration.bcp_preflight import (
            _check_bcp,
            _check_msal_for_mfa,
            _check_odbc_driver,
            _check_pyodbc,
        )

    for item in (
        _check_pyodbc(_log),
        _check_odbc_driver(_log),
        _check_bcp(_log, install_if_missing=False),
        _check_msal_for_mfa({}),
    ):
        items.append((f"{item.category}/{item.name}", item.passed, item.message))
        _log(f"{'[OK]' if item.passed else '[FAIL]'} {item.category}/{item.name}: {item.message}")
    return items
