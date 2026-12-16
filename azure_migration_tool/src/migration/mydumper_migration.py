# Author: Satish Chauhan

"""MariaDB/MySQL logical migration via mydumper and myloader."""

from __future__ import annotations

import re
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Callable, List, Optional, Sequence, Tuple

# phase, pct, bytes_done, bytes_goal, detail, chunks_done, chunks_total (0 = N/A)
MigrationProgressFn = Callable[..., None]

from ..utils.mydumper_tools import (
    ensure_legacy_mariadb_client_python,
    find_mydumper_exe,
    find_myloader_exe,
    find_mysql_cli_exe,
    find_legacy_mysqldump_exe,
    find_mysqldump_exe,
    install_instructions,
    migration_engine_label,
    migration_engine_ready,
    needs_legacy_mysqldump,
    pick_mysqldump_exe,
    prepare_mydumper_env,
    tool_version_lines,
)
from ..utils.subprocess_utils import popen_silent, run_silent


MYSQL_ENTRA_AUTHS = frozenset({"entra_mfa", "azure_cli", "device_code"})


@dataclass
class MysqlEndpoint:
    host: str
    port: int
    user: str
    password: str
    database: str
    use_ssl: bool = False
    auth: str = "sql"
    entra_login: str = ""


def _is_azure_mysql_host(host: str) -> bool:
    return "mysql.database.azure.com" in (host or "").strip().lower()


def materialize_mysql_endpoint(
    ep: MysqlEndpoint,
    *,
    log: Optional[Callable[[str], None]] = None,
) -> MysqlEndpoint:
    """Resolve Entra token password and SSL for Azure MySQL endpoints."""
    auth = (ep.auth or "sql").strip().lower()
    use_ssl = bool(ep.use_ssl) or _is_azure_mysql_host(ep.host)
    password = ep.password or ""
    login_user = ep.user
    if auth in MYSQL_ENTRA_AUTHS:
        try:
            from gui.utils.mysql_connection import materialize_mysql_gui_credentials
        except ImportError:
            from azure_migration_tool.gui.utils.mysql_connection import materialize_mysql_gui_credentials

        login_user, password, use_ssl, _wire_auth = materialize_mysql_gui_credentials(
            ep.host,
            user=ep.user or "",
            password=ep.password,
            auth=auth,
            use_ssl=use_ssl,
            log=log,
            port=int(ep.port),
            entra_login=ep.entra_login,
        )
    return MysqlEndpoint(
        host=ep.host,
        port=ep.port,
        user=login_user,
        password=password,
        database=ep.database,
        use_ssl=use_ssl,
        auth=auth,
        entra_login=ep.entra_login,
    )


MAX_MYDUMPER_THREADS = 32


def clamp_mydumper_threads(threads: int) -> int:
    """Parallel dump/load workers (bounded for Azure connection limits)."""
    return max(1, min(MAX_MYDUMPER_THREADS, int(threads)))


@dataclass
class MydumperOptions:
    threads: int = 4
    compress: bool = True
    less_locking: bool = True
    routines: bool = True
    triggers: bool = True
    events: bool = False
    table_regex: str = ""
    tables: Tuple[str, ...] = ()
    mydumper_exe: str = ""
    myloader_exe: str = ""


def _write_defaults_file(
    path: Path,
    section: str,
    ep: MysqlEndpoint,
    *,
    log: Optional[Callable[[str], None]] = None,
) -> None:
    ep = materialize_mysql_endpoint(ep, log=log)
    lines = [
        f"[{section}]",
        f"host={ep.host}",
        f"user={ep.user}",
        f"password={ep.password}",
        f"port={ep.port}",
    ]
    if ep.use_ssl:
        lines.append("ssl=on")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _connect_endpoint(ep: MysqlEndpoint, timeout: int, log=None, on_login=None):
    try:
        from gui.utils.mysql_connection import connect_to_mysql_mariadb
    except ImportError:
        from azure_migration_tool.gui.utils.mysql_connection import connect_to_mysql_mariadb

    return connect_to_mysql_mariadb(
        host=ep.host, port=ep.port, database=ep.database, user=ep.user,
        password=ep.password, auth=ep.auth, timeout=timeout, use_ssl=ep.use_ssl,
        entra_login=ep.entra_login, logger_obj=log, on_login=on_login,
    )


def test_mysql_endpoint(
    ep: MysqlEndpoint, *, timeout: int = 30, log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, str]:
    """Use the same login as Refresh and keep the verified mapping for all workers."""
    def verified(name):
        ep.entra_login = name

    try:
        conn = _connect_endpoint(ep, timeout, log, verified)
        with closing(conn), closing(conn.cursor()) as cur:
            cur.execute("SELECT VERSION()")
            row = cur.fetchone()
        return True, f"Connected. Server version: {row[0] if row else 'unknown'}"
    except Exception as exc:
        return False, str(exc)


def estimate_mysql_database_bytes(
    ep: MysqlEndpoint, *, timeout: int = 60, log: Optional[Callable[[str], None]] = None,
) -> int:
    """Approximate on-disk data+index bytes for a database (information_schema)."""
    db = (ep.database or "").strip()
    if not db:
        return 0
    sql = (
        "SELECT COALESCE(SUM(data_length + index_length), 0) "
        "FROM information_schema.tables WHERE table_schema = %s"
    )

    try:
        with closing(_connect_endpoint(ep, timeout, log)) as conn, closing(conn.cursor()) as cur:
            cur.execute(sql, (db,))
            row = cur.fetchone()
            return int(row[0] or 0) if row else 0
    except Exception:
        return 0


def get_server_version(ep: MysqlEndpoint, *, timeout: int = 30) -> str:
    """Return SERVER VERSION() string or empty."""
    ep = materialize_mysql_endpoint(ep)
    try:
        import mariadb

        kwargs = dict(
            host=ep.host.strip(),
            port=int(ep.port),
            user=ep.user.strip(),
            password=ep.password or "",
            database=ep.database.strip(),
            connect_timeout=int(timeout),
        )
        if ep.use_ssl:
            kwargs["ssl"] = True
        conn = mariadb.connect(**kwargs)
        cur = conn.cursor()
        cur.execute("SELECT VERSION()")
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row and row[0]:
            return str(row[0]).strip()
    except Exception:
        pass
    try:
        import pymysql

        ssl = {"ssl": {}} if ep.use_ssl else None
        conn = pymysql.connect(
            host=ep.host.strip(),
            port=int(ep.port),
            user=ep.user.strip(),
            password=ep.password or "",
            database=ep.database.strip(),
            connect_timeout=int(timeout),
            charset="utf8mb4",
            ssl=ssl,
        )
        cur = conn.cursor()
        cur.execute("SELECT VERSION()")
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row and row[0]:
            return str(row[0]).strip()
    except Exception:
        pass
    return ""


def _is_mydumper_artifact_dir(path: Path) -> bool:
    if not path.is_dir():
        return False
    if (path / "metadata").is_file():
        return True
    return any(path.glob("*-schema.sql"))


def preflight(
    source: MysqlEndpoint,
    target: Optional[MysqlEndpoint],
    opts: MydumperOptions,
    *,
    test_target: bool = True,
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, List[str]]:
    lines: List[str] = []
    lines.append(f"Engine: {migration_engine_label()}")
    if find_mydumper_exe(override=opts.mydumper_exe or None) and find_myloader_exe(
        override=opts.myloader_exe or None
    ):
        lines.extend(
            tool_version_lines(
                mydumper_override=opts.mydumper_exe or None,
                myloader_override=opts.myloader_exe or None,
            )
        )
    else:
        dump_exe = find_mysqldump_exe()
        mysql_exe = find_mysql_cli_exe()
        if dump_exe:
            lines.append(f"mysqldump: {dump_exe}")
        if mysql_exe:
            lines.append(f"mysql: {mysql_exe}")

    lines.append(
        f"Source server/database: {source.host.strip()} / `{source.database.strip()}`"
    )
    ok_src, msg_src = test_mysql_endpoint(source, log=log)
    lines.append(f"Source: {'OK' if ok_src else 'FAIL'} — {msg_src}")

    legacy_dump_ok = True
    if ok_src and not (
        find_mydumper_exe(override=opts.mydumper_exe or None)
        and find_myloader_exe(override=opts.myloader_exe or None)
    ):
        ver_match = re.search(r"Server version:\s*(\S+)", msg_src)
        src_ver = ver_match.group(1) if ver_match else get_server_version(source)
        if src_ver and needs_legacy_mysqldump(src_ver):
            legacy_exe = find_legacy_mysqldump_exe()
            if legacy_exe:
                lines.append(f"Legacy mysqldump (source < 10.2): {legacy_exe}")
            else:
                legacy_dump_ok = False
                lines.append(
                    "Legacy mysqldump: MISSING — required for MariaDB/MySQL 10.1 sources. "
                    "Use the full setup installer (includes MariaDB 10.1.48 client), not a download at migration time."
                )

    ok_tgt = True
    if test_target and target is not None:
        tgt_auth = (target.auth or "sql").strip().lower()
        if tgt_auth in MYSQL_ENTRA_AUTHS:
            lines.append(f"Target authentication: Microsoft Entra ({tgt_auth})")
        lines.append(
            f"Target server/database: {target.host.strip()} / `{target.database.strip()}`"
        )
        ok_tgt, msg_tgt = test_mysql_endpoint(target, log=log)
        lines.append(f"Target: {'OK' if ok_tgt else 'FAIL'} — {msg_tgt}")
        if (
            source.database.strip().lower() != target.database.strip().lower()
        ):
            lines.append(
                "Database names differ — dump will be rewritten on restore to use the target name."
            )

    tools_ok = migration_engine_ready()
    return (
        tools_ok
        and legacy_dump_ok
        and ok_src
        and (not test_target or target is None or ok_tgt),
        lines,
    )


def _build_mydumper_cmd(
    exe: str,
    ep: MysqlEndpoint,
    output_dir: Path,
    opts: MydumperOptions,
    defaults_file: Path,
) -> List[str]:
    cmd = [
        exe,
        f"--defaults-extra-file={defaults_file}",
        f"--database={ep.database.strip()}",
        f"--outputdir={str(output_dir)}",
        f"--threads={clamp_mydumper_threads(opts.threads)}",
        "--verbose=2",
    ]
    if opts.compress:
        cmd.append("--compress")
    if opts.less_locking:
        cmd.append("--less-locking")
    if opts.routines:
        cmd.append("--routines")
    if opts.triggers:
        cmd.append("--triggers")
    if opts.events:
        cmd.append("--events")
    if ep.use_ssl:
        cmd.append("--ssl")
    regex = (opts.table_regex or "").strip()
    if regex:
        cmd.append(f"--regex={regex}")
    return cmd


def _build_myloader_cmd(
    exe: str,
    ep: MysqlEndpoint,
    input_dir: Path,
    opts: MydumperOptions,
    defaults_file: Path,
) -> List[str]:
    cmd = [
        exe,
        f"--defaults-extra-file={defaults_file}",
        f"--database={ep.database.strip()}",
        f"--directory={str(input_dir)}",
        f"--threads={clamp_mydumper_threads(opts.threads)}",
        "--verbose=2",
        "--overwrite-tables",
    ]
    if ep.use_ssl:
        cmd.append("--ssl")
    return cmd


STATUS_HEARTBEAT_SEC = 40
PROGRESS_POLL_SEC = 2


def _format_bytes(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024**2:
        return f"{n / 1024:.1f} KiB"
    if n < 1024**3:
        return f"{n / 1024**2:.1f} MiB"
    return f"{n / 1024**3:.2f} GiB"


def _transfer_time_goal_seconds(
    size_bytes: int, prior_step_elapsed_sec: float = 0
) -> float:
    """Rough duration for progress when byte counters lag (backup file flush, Azure metadata)."""
    mb_per_sec = 1.25 * 1024 * 1024
    by_size = (size_bytes / mb_per_sec) if size_bytes > 0 else 600.0
    est = by_size
    if prior_step_elapsed_sec >= 45:
        est = max(est, prior_step_elapsed_sec * 1.15)
    return max(120.0, min(86400.0, est))


def _restore_time_goal_seconds(dump_bytes: int, backup_elapsed_sec: float = 0) -> float:
    return _transfer_time_goal_seconds(dump_bytes, backup_elapsed_sec)


def _call_migration_progress(
    callback: Optional[MigrationProgressFn],
    phase: str,
    pct: float,
    current: int,
    goal: int,
    detail: str = "",
    *,
    chunks_done: int = 0,
    chunks_total: int = 0,
) -> None:
    if callback is None:
        return
    try:
        callback(phase, pct, current, goal, detail, chunks_done, chunks_total)
    except TypeError:
        try:
            callback(phase, pct, current, goal, detail)
        except TypeError:
            callback(phase, pct, current, goal)


def _path_progress_size(path: Path) -> int:
    if path.is_file():
        try:
            return path.stat().st_size
        except OSError:
            return 0
    if not path.is_dir():
        return 0
    total = 0
    try:
        for child in path.rglob("*"):
            if child.is_file():
                try:
                    total += child.stat().st_size
                except OSError:
                    pass
    except OSError:
        pass
    return total


def _progress_status_line(progress_paths: Optional[List[Path]]) -> str:
    if not progress_paths:
        return ""
    parts: List[str] = []
    for p in progress_paths:
        size = _path_progress_size(p)
        if size > 0 or p.exists():
            parts.append(f"{p.name}: {_format_bytes(size)}")
    return ", ".join(parts)


def _redact_cmd(cmd: List[str]) -> str:
    parts = []
    for part in cmd:
        if part.startswith("--password="):
            parts.append("--password=***")
        elif part.startswith("--defaults-extra-file="):
            parts.append("--defaults-extra-file=<redacted>")
        else:
            parts.append(part)
    return " ".join(parts)


def _stdout_line_visible(text: str, *, quiet_stdout: bool) -> bool:
    if not quiet_stdout:
        return True
    low = text.lower()
    return any(
        token in low
        for token in ("error", "warning", "denied", "failed", "mysqldump:", "mydumper", "myloader")
    )


def _mysql_client_source_path(path: Path) -> str:
    """Path form for mysql client's ``source`` command (forward slashes)."""
    return str(path.resolve()).replace("\\", "/")


def _mysql_quote_db(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


def remap_mysql_dump_database(
    sql_file: Path,
    source_db: str,
    target_db: str,
    log: Callable[[str], None],
) -> None:
    """
    Rewrite mysqldump output when source and target database names differ.

    Without this, ``USE `source_db``` inside the dump loads data into the source
    schema on Azure even though the mysql client connected to ``target_db``.
    """
    src = (source_db or "").strip()
    tgt = (target_db or "").strip()
    if not src or not tgt or src.lower() == tgt.lower():
        return

    src_q = _mysql_quote_db(src)
    tgt_q = _mysql_quote_db(tgt)
    qual_from = f"{src_q}."
    qual_to = f"{tgt_q}."
    sql_file = Path(sql_file)
    tmp = sql_file.with_name(sql_file.name + ".remap_tmp")
    changed = False
    log(
        f"Source database `{src}` != target `{tgt}` — rewriting dump SQL "
        f"so data loads into `{tgt}` on Azure."
    )
    try:
        with sql_file.open("r", encoding="utf-8", errors="replace") as fin, tmp.open(
            "w", encoding="utf-8", newline="\n"
        ) as fout:
            for line in fin:
                new_line = line
                if src_q in new_line:
                    if qual_from in new_line:
                        new_line = new_line.replace(qual_from, qual_to)
                    if f"USE {src_q}" in new_line:
                        new_line = new_line.replace(f"USE {src_q}", f"USE {tgt_q}")
                    if "CREATE DATABASE" in new_line.upper():
                        new_line = new_line.replace(src_q, tgt_q)
                    if new_line != line:
                        changed = True
                fout.write(new_line)
        if changed:
            tmp.replace(sql_file)
            log(f"Dump remapped for target database `{tgt}`.")
        else:
            tmp.unlink(missing_ok=True)
            log(
                f"Warning: dump did not contain `{src}` — check data landed in `{tgt}`."
            )
    except Exception:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
        raise


def remap_mysql_dump_table_name(
    sql_file: Path,
    source_table: str,
    target_table: str,
    log: Callable[[str], None],
) -> None:
    """Rewrite table identifiers in mysqldump output when dest table name differs."""
    src_name = (source_table or "").strip()
    tgt_name = (target_table or "").strip()
    if not src_name or not tgt_name or src_name.lower() == tgt_name.lower():
        return
    src_q = _mysql_quote_db(src_name)
    tgt_q = _mysql_quote_db(tgt_name)
    sql_file = Path(sql_file)
    tmp = sql_file.with_name(sql_file.name + ".table_remap_tmp")
    log(f"Remapping dump table {src_q} -> {tgt_q} for target.")
    patterns = (
        (f"DROP TABLE IF EXISTS {src_q}", f"DROP TABLE IF EXISTS {tgt_q}"),
        (f"DROP TABLE {src_q}", f"DROP TABLE {tgt_q}"),
        (f"CREATE TABLE {src_q}", f"CREATE TABLE {tgt_q}"),
        (f"INSERT INTO {src_q}", f"INSERT INTO {tgt_q}"),
        (f"LOCK TABLES {src_q}", f"LOCK TABLES {tgt_q}"),
        (f"ALTER TABLE {src_q}", f"ALTER TABLE {tgt_q}"),
    )
    changed = False
    try:
        with sql_file.open("r", encoding="utf-8", errors="replace") as fin, tmp.open(
            "w", encoding="utf-8", newline="\n"
        ) as fout:
            for line in fin:
                new_line = line
                for old, new in patterns:
                    if old in new_line:
                        new_line = new_line.replace(old, new)
                if new_line != line:
                    changed = True
                fout.write(new_line)
        if changed:
            tmp.replace(sql_file)
        else:
            tmp.unlink(missing_ok=True)
            log(f"Warning: dump did not contain table {src_q}; target table may be unchanged.")
    except Exception:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
        raise


def _monitor_running_process(
    proc: subprocess.Popen,
    log: Callable[[str], None],
    cancel: Optional[threading.Event],
    *,
    progress_paths: Optional[List[Path]] = None,
    heartbeat_sec: int = STATUS_HEARTBEAT_SEC,
    quiet_stdout: bool = False,
    progress_phase: str = "backup",
    byte_goal: int = 0,
    byte_measurer: Optional[Callable[[], int]] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    progress_time_goal_sec: float = 0,
    progress_poll_sec: int = PROGRESS_POLL_SEC,
    progress_context: str = "",
) -> int:

    def _measure_bytes() -> int:
        if byte_measurer is not None:
            try:
                return max(0, int(byte_measurer()))
            except Exception:
                return 0
        if progress_paths:
            return _path_progress_size(progress_paths[0])
        return 0

    def _progress_detail(current: int, goal: int) -> str:
        elapsed = int(time.monotonic() - start)
        em = f"{elapsed // 60}m {elapsed % 60:02d}s"
        ctx = (progress_context or "").strip()
        if progress_phase == "backup":
            path = progress_paths[0] if progress_paths else None
            fname = path.name if path else "dump.sql"
            if goal > 0:
                line = (
                    f"Writing {fname}: {_format_bytes(current)} / ~{_format_bytes(goal)} — {em}"
                )
            else:
                line = f"Writing {fname}: {_format_bytes(current)} — {em}"
        elif progress_phase == "restore":
            dump_sz = _path_progress_size(progress_paths[0]) if progress_paths else 0
            dump_note = f"from {_format_bytes(dump_sz)} dump — " if dump_sz > 0 else ""
            if goal > 0:
                line = (
                    f"{dump_note}loaded ~{_format_bytes(current)} / ~{_format_bytes(goal)} on target — {em}"
                )
            else:
                line = f"{dump_note}loading… {_format_bytes(current)} on target — {em}"
        else:
            line = f"{_format_bytes(current)} — {em}"
        if ctx:
            return f"{ctx} | {line}"
        return line

    def _emit_progress(*, final: bool = False) -> None:
        if progress_callback is None:
            return
        current = _measure_bytes()
        goal = int(byte_goal) if byte_goal > 0 else 0
        detail = _progress_detail(current, goal)
        if final:
            report_bytes = max(current, goal) if goal > 0 else current
            _call_migration_progress(
                progress_callback,
                progress_phase,
                100.0,
                report_bytes,
                goal or report_bytes or 1,
                detail,
            )
            return
        if goal > 0:
            pct_bytes = min(99.0, current * 100.0 / goal)
        else:
            pct_bytes = 0.0
        pct = pct_bytes
        time_goal = float(progress_time_goal_sec or 0)
        if time_goal > 0:
            elapsed = time.monotonic() - start
            pct_time = min(99.0, elapsed * 100.0 / time_goal)
            pct = max(pct_bytes, pct_time)
        _call_migration_progress(
            progress_callback, progress_phase, pct, current, goal, detail
        )
    def _drain_streams() -> None:
        try:
            if proc.stdout is not None:
                for line in proc.stdout:
                    text = line.rstrip()
                    if text and _stdout_line_visible(text, quiet_stdout=quiet_stdout):
                        log(text)
            if proc.stderr is not None:
                for line in proc.stderr:
                    text = line.rstrip()
                    if text and _stdout_line_visible(text, quiet_stdout=quiet_stdout):
                        log(text)
        except (ValueError, OSError):
            pass

    reader = threading.Thread(target=_drain_streams, daemon=True)
    reader.start()
    start = time.monotonic()
    last_log_mono = start
    poll = max(1, min(int(progress_poll_sec), heartbeat_sec))
    _emit_progress()
    try:
        while proc.poll() is None:
            if cancel is not None and cancel.is_set():
                proc.terminate()
                log("Cancelled — terminating process...")
                break
            _emit_progress()
            now = time.monotonic()
            if now - last_log_mono >= heartbeat_sec:
                elapsed = int(now - start)
                msg = f"Still running ({elapsed // 60}m {elapsed % 60}s elapsed)"
                extra = _progress_status_line(progress_paths)
                if extra:
                    msg += f" — {extra}"
                if progress_context:
                    msg = f"{progress_context} — {msg}"
                log(msg)
                last_log_mono = now
            time.sleep(poll)
        proc.wait()
        _emit_progress(final=True)
    finally:
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except Exception:
                    pass
    reader.join(timeout=5)
    return int(proc.returncode or 0)


def _stream_process(
    cmd: List[str],
    env: dict,
    log: Callable[[str], None],
    cancel: Optional[threading.Event],
    *,
    progress_paths: Optional[List[Path]] = None,
    heartbeat_sec: int = STATUS_HEARTBEAT_SEC,
    quiet_stdout: bool = False,
    discard_pipe_stdout: bool = False,
    progress_phase: str = "backup",
    byte_goal: int = 0,
    byte_measurer: Optional[Callable[[], int]] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    progress_time_goal_sec: float = 0,
    progress_poll_sec: int = PROGRESS_POLL_SEC,
    progress_context: str = "",
) -> int:
    """Run a child process with periodic heartbeats.

    ``discard_pipe_stdout`` avoids Windows pipe deadlocks when the tool writes
    heavily to stderr/stdout (e.g. mysqldump) while also writing a result file.
    """
    if discard_pipe_stdout:
        proc = popen_silent(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
    else:
        proc = popen_silent(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
        )
    return _monitor_running_process(
        proc,
        log,
        cancel,
        progress_paths=progress_paths,
        heartbeat_sec=heartbeat_sec,
        quiet_stdout=quiet_stdout,
        progress_phase=progress_phase,
        byte_goal=byte_goal,
        byte_measurer=byte_measurer,
        progress_callback=progress_callback,
        progress_time_goal_sec=progress_time_goal_sec,
        progress_poll_sec=progress_poll_sec,
        progress_context=progress_context,
    )


def run_mysqldump(
    source: MysqlEndpoint,
    output_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    size_goal_bytes: Optional[int] = None,
) -> Path:
    byte_goal = int(size_goal_bytes or 0)
    if byte_goal <= 0:
        byte_goal = estimate_mysql_database_bytes(source)
        if byte_goal > 0:
            log(f"Estimated database size on source: {_format_bytes(byte_goal)}")
    version = get_server_version(source)
    if version:
        log(f"Source server version: {version}")
    if version and needs_legacy_mysqldump(version) and not find_legacy_mysqldump_exe():
        _, msg = ensure_legacy_mariadb_client_python(log=log, allow_download=False)
        raise RuntimeError(msg)
    exe = pick_mysqldump_exe(version or None)
    if not exe:
        raise RuntimeError(install_instructions())
    if version and needs_legacy_mysqldump(version):
        log(f"Using legacy mysqldump: {exe}")
    else:
        log(f"Using mysqldump: {exe}")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    sql_file = output_dir / "dump.sql"
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_mysqldump_") as tmp:
        defaults = Path(tmp) / "client.cnf"
        _write_defaults_file(defaults, "client", source, log=log)
        db = source.database.strip()

        def _build_cmd(*, routines: bool, triggers: bool, events: bool) -> List[str]:
            command = [
                exe,
                f"--defaults-extra-file={defaults}",
                "--single-transaction",
                db,
            ]
            tbls = tuple(t for t in (opts.tables or ()) if (t or "").strip())
            if tbls:
                command.append("--add-drop-table")
                command.extend(tbls)
            command.append(f"--result-file={sql_file}")
            if routines:
                command.append("--routines")
            if triggers:
                command.append("--triggers")
            if events:
                command.append("--events")
            if source.use_ssl:
                command.append("--ssl")
            return command

        routines = bool(opts.routines)
        triggers = bool(opts.triggers)
        events = bool(opts.events)
        rc = 1
        for attempt in range(4):
            cmd = _build_cmd(routines=routines, triggers=triggers, events=events)
            if sql_file.is_file():
                sql_file.unlink()
            log(f"Running: {_redact_cmd(cmd)}")
            backup_time_goal = _transfer_time_goal_seconds(byte_goal)
            log(
                f"Backup in progress — dumping `{db}` (progress updates every few seconds)…"
            )
            rc = _stream_process(
                cmd,
                env,
                log,
                cancel,
                progress_paths=[sql_file],
                quiet_stdout=True,
                discard_pipe_stdout=True,
                progress_phase="backup",
                byte_goal=byte_goal,
                progress_callback=progress_callback,
                progress_time_goal_sec=backup_time_goal,
                progress_context=f"Source {db} @ {source.host.strip()}",
            )
            if cancel is not None and cancel.is_set():
                raise RuntimeError("Dump was cancelled.")
            if rc == 0:
                break
            if events:
                log("Backup retry without events (user may lack EVENT privilege)…")
                events = False
                continue
            if routines:
                log("Backup retry without routines (user may lack SHOW ROUTINE privilege)…")
                routines = False
                continue
            break
        if rc != 0:
            raise RuntimeError(f"mysqldump failed (exit code {rc}).")
    if not sql_file.is_file() or sql_file.stat().st_size < 10:
        raise RuntimeError("mysqldump produced no output.")
    log(f"Dump complete — {sql_file.name}: {_format_bytes(sql_file.stat().st_size)}")
    return output_dir


def _dump_tokens(delimiter: str) -> re.Pattern:
    # Skip entire quoted strings in the regex engine, not one Python iteration
    # per byte of a multi-MiB INSERT. An unfinished quote/comment needs another line.
    return re.compile(
        r"""'[^'\\]*(?:\\.[^'\\]*)*'|"[^"\\]*(?:\\.[^"\\]*)*"|`[^`]*`"""
        r"""|/\*.*?\*/|--(?=\s|$)[^\n]*|\#[^\n]*"""
        r"""|(?P<unfinished>['"`]|/\*)|(?P<end>""" + re.escape(delimiter) + ")",
        re.DOTALL,
    )


def _iter_mysql_dump_statements(path: Path):
    """
    Yield SQL statements from a mysqldump file.

    Honors ``DELIMITER`` lines (required for triggers/routines) and splits only on
    the active delimiter outside quotes.
    """
    delimiter = ";"
    tokens = _dump_tokens(delimiter)
    pending: List[str] = []

    with path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
        for line in fh:
            if not pending:
                line = line.lstrip()
                if not line or line.startswith(("-- ", "--\n", "--\r", "#")):
                    continue
                if line[:10].upper().rstrip() == "DELIMITER":
                    parts = line.strip().split(None, 1)
                    if len(parts) == 2:
                        delimiter = parts[1]
                        tokens = _dump_tokens(delimiter)
                        continue
            pending.append(line)
            if delimiter not in line:
                continue
            text = "".join(pending)
            pending.clear()
            start = 0
            for match in tokens.finditer(text):
                if match.lastgroup == "unfinished":
                    break
                if match.lastgroup == "end":
                    stmt = text[start:match.start()].strip()
                    if stmt:
                        yield stmt
                    start = match.end()
            rest = text[start:].lstrip()
            if rest and not rest.startswith(("-- ", "#")):
                pending.append(rest)

        tail = "".join(pending).strip()
        if tail:
            yield tail


def remap_mydumper_artifact_database(
    input_dir: Path,
    source_db: str,
    target_db: str,
    log: Callable[[str], None],
) -> None:
    """Rename mydumper output files/metadata when the target database name differs."""
    src = (source_db or "").strip()
    tgt = (target_db or "").strip()
    if not src or not tgt or src.lower() == tgt.lower():
        return
    root = Path(input_dir)
    if not root.is_dir():
        return
    prefix = f"{src}."
    for path in list(root.iterdir()):
        if not path.is_file() or not path.name.startswith(prefix):
            continue
        new_name = f"{tgt}.{path.name[len(prefix) :]}"
        dest = path.with_name(new_name)
        if dest.exists():
            dest.unlink()
        path.rename(dest)
    meta = root / "metadata"
    if meta.is_file():
        raw = meta.read_text(encoding="utf-8", errors="replace")
        if src in raw:
            meta.write_text(raw.replace(src, tgt), encoding="utf-8")
    log(f"Mydumper folder remapped for load: `{src}` -> `{tgt}`.")


def _mydumper_restore_file_groups(
    input_dir: Path,
) -> Tuple[List[Path], List[Path], List[Path]]:
    """
    Group mydumper .sql artifacts for ordered restore.

    Returns (preamble, table_schema, table_data) file paths.
    """
    preamble: List[Path] = []
    schema_files: List[Path] = []
    data_files: List[Path] = []
    for path in sorted(input_dir.glob("*.sql"), key=lambda p: p.name.lower()):
        name = path.name.lower()
        if name == "dump.sql":
            continue
        if name.endswith("-schema.sql"):
            schema_files.append(path)
        elif "-schema-" in name:
            preamble.append(path)
        else:
            data_files.append(path)
    return preamble, schema_files, data_files


def _pymysql_connect(target: MysqlEndpoint, *, log: Optional[Callable[[str], None]] = None):
    import pymysql
    from pymysql.constants import CLIENT

    ep = materialize_mysql_endpoint(target, log=log)
    ssl = {"ssl": {}} if ep.use_ssl else None
    conn = pymysql.connect(
        host=ep.host.strip(),
        port=int(ep.port),
        user=ep.user.strip(),
        password=ep.password or "",
        database=ep.database.strip(),
        connect_timeout=120,
        read_timeout=8 * 3600,
        write_timeout=8 * 3600,
        charset="utf8mb4",
        ssl=ssl,
        autocommit=True,
        client_flag=CLIENT.MULTI_STATEMENTS,
    )
    with conn.cursor() as cur:
        cur.execute("SET SESSION net_read_timeout=28800, net_write_timeout=28800")
    return conn


_RESTORE_BATCH_BYTES = 8 * 1024 * 1024
_RESTORE_BATCH_STATEMENTS = 256


def _mysql_restore_batches(sql_file: Path, limit: int, cancel: Optional[threading.Event]):
    """Pack consecutive inserts into bounded requests without changing SQL order."""
    pending: List[str] = []
    size = 0
    for stmt in _iter_mysql_dump_statements(sql_file):
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Load was cancelled.")
        nbytes = len(stmt) if stmt.isascii() else len(stmt.encode("utf-8"))
        insert = stmt[:13].upper().startswith(("INSERT INTO ", "REPLACE INTO "))
        # Keep DDL, session settings and routines separate. Count the separator
        # between statements against the server's packet limit as well.
        if pending and (
            not insert or size + 2 + nbytes > limit or len(pending) >= _RESTORE_BATCH_STATEMENTS
        ):
            yield ";\n".join(pending), size
            pending.clear()
            size = 0
        if not insert or nbytes >= limit:
            yield stmt, nbytes
        else:
            size += nbytes + (2 if pending else 0)
            pending.append(stmt)
    if pending:
        yield ";\n".join(pending), size


def _restore_batch_limit_from_cursor(cur) -> int:
    cur.execute("SELECT @@SESSION.max_allowed_packet")
    row = cur.fetchone()
    packet = int(row[0]) if row and row[0] is not None else _RESTORE_BATCH_BYTES
    return min(_RESTORE_BATCH_BYTES, max(1, packet - 1024))


def _count_mysql_restore_batches(sql_file: Path, limit: int) -> int:
    return sum(1 for _ in _mysql_restore_batches(sql_file, limit, None))


def _pymysql_load_sql_file(
    target: MysqlEndpoint,
    sql_file: Path,
    log: Callable[[str], None],
    *,
    disable_foreign_key_checks: bool = False,
    cancel: Optional[threading.Event] = None,
    on_stmt_bytes: Optional[Callable[[int], None]] = None,
    chunk_progress: Optional[dict] = None,
) -> None:
    """Load a dump on one session, preserving locks and transaction boundaries."""
    if cancel is not None and cancel.is_set():
        raise RuntimeError("Load was cancelled.")
    with closing(_pymysql_connect(target, log=log)) as conn, conn.cursor() as cur:
        limit = _restore_batch_limit_from_cursor(cur)
        if disable_foreign_key_checks:
            cur.execute("SET SESSION FOREIGN_KEY_CHECKS=0")

        for sql, nbytes in _mysql_restore_batches(Path(sql_file), limit, cancel):
            if cancel is not None and cancel.is_set():
                raise RuntimeError("Load was cancelled.")
            # A lost response may follow a committed insert. Never replay a
            # partially applied batch or continue on a session missing its SETs.
            cur.execute(sql)
            while cur.nextset() is not None:
                pass
            if on_stmt_bytes is not None:
                on_stmt_bytes(nbytes)
            if chunk_progress is not None:
                lock = chunk_progress.get("lock")
                if lock is not None:
                    with lock:
                        chunk_progress["done"] = int(chunk_progress.get("done", 0)) + 1
                        done = int(chunk_progress["done"])
                        total = int(chunk_progress.get("total", 0))
                else:
                    chunk_progress["done"] = int(chunk_progress.get("done", 0)) + 1
                    done = int(chunk_progress["done"])
                    total = int(chunk_progress.get("total", 0))
                notify = chunk_progress.get("notify")
                if notify is not None:
                    notify(done, total)


def _run_mydumper_restore_via_pymysql(
    target: MysqlEndpoint,
    input_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    restore_goal_bytes: Optional[int] = None,
    restore_time_goal_sec: Optional[float] = None,
    progress_context: str = "",
    disable_foreign_key_checks: bool = True,
) -> None:
    """Load mydumper per-table files in parallel (Microsoft Entra / pymysql path)."""
    input_dir = Path(input_dir)
    preamble, schema_files, data_files = _mydumper_restore_file_groups(input_dir)
    if not preamble and not schema_files and not data_files:
        raise ValueError(f"No mydumper SQL files found in {input_dir}")

    workers = clamp_mydumper_threads(opts.threads)
    all_paths = [*preamble, *schema_files, *data_files]
    file_count = len(all_paths)
    byte_goal = sum(p.stat().st_size for p in all_paths)

    with closing(_pymysql_connect(target, log=log)) as conn, conn.cursor() as cur:
        batch_limit = _restore_batch_limit_from_cursor(cur)
    chunks_total = sum(_count_mysql_restore_batches(p, batch_limit) for p in all_paths)
    chunk_state = {"done": 0, "total": chunks_total, "lock": threading.Lock()}
    progress_bytes = [0]
    progress_lock = threading.Lock()

    def _notify_chunks(done: int, total: int) -> None:
        with progress_lock:
            current = progress_bytes[0]
        pct = min(99.0, current * 100.0 / byte_goal) if byte_goal > 0 else 0.0
        if total > 0:
            pct = max(pct, min(99.0, done * 100.0 / total))
        detail = f"processed ~{_format_bytes(current)} / {_format_bytes(byte_goal)} of SQL"
        if progress_context:
            detail = f"{progress_context} | {detail}"
        _call_migration_progress(
            progress_callback,
            "restore",
            pct,
            current,
            byte_goal,
            detail,
            chunks_done=done,
            chunks_total=total,
        )

    chunk_state["notify"] = _notify_chunks
    log(
        "Restore via Python connector (Microsoft Entra) — "
        f"{file_count} mydumper file(s), {chunks_total} load chunk(s), "
        f"up to {workers} parallel worker(s)."
    )
    files_done = [0]
    start = time.monotonic()
    stop_poll = threading.Event()

    def _note_bytes(n: int) -> None:
        with progress_lock:
            progress_bytes[0] += n

    def _load_file(path: Path) -> None:
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Load was cancelled.")
        _pymysql_load_sql_file(
            target,
            path,
            log,
            disable_foreign_key_checks=disable_foreign_key_checks,
            cancel=cancel,
            on_stmt_bytes=_note_bytes,
            chunk_progress=chunk_state,
        )
        with progress_lock:
            files_done[0] += 1
        log(f"Loaded `{path.name}` ({files_done[0]}/{file_count} files).")

    def _poll_progress() -> None:
        last_log = start
        while not stop_poll.is_set():
            if cancel is not None and cancel.is_set():
                return
            with progress_lock:
                current, completed = progress_bytes[0], files_done[0]
            with chunk_state["lock"]:
                chunks_done, chunks_total = chunk_state["done"], chunk_state["total"]
            pct = min(99.0, current * 100.0 / byte_goal) if byte_goal > 0 else 0.0
            elapsed = time.monotonic() - start
            detail = (
                f"processed ~{_format_bytes(current)} / {_format_bytes(byte_goal)} of SQL"
                if byte_goal > 0
                else "loading…"
            )
            if progress_context:
                detail = f"{progress_context} | {detail}"
            detail = f"{detail} | {completed}/{file_count} files"
            _call_migration_progress(
                progress_callback,
                "restore",
                pct,
                current,
                byte_goal,
                detail,
                chunks_done=chunks_done,
                chunks_total=chunks_total,
            )
            if time.monotonic() - last_log >= 40:
                log(f"Restore still running ({int(elapsed)}s elapsed) — {detail}")
                last_log = time.monotonic()
            stop_poll.wait(2.0)

    def _run_parallel(paths: Sequence[Path]) -> None:
        if not paths:
            return
        if workers == 1 or len(paths) == 1:
            for path in paths:
                _load_file(path)
            return
        with ThreadPoolExecutor(max_workers=min(workers, len(paths))) as pool:
            futures = [pool.submit(_load_file, path) for path in paths]
            for fut in as_completed(futures):
                fut.result()

    poller = threading.Thread(target=_poll_progress, daemon=True)
    poller.start()
    try:
        for path in preamble:
            _load_file(path)
        _run_parallel(schema_files)
        _run_parallel(data_files)
    finally:
        stop_poll.set()
        poller.join(timeout=5)

    if cancel is not None and cancel.is_set():
        raise RuntimeError("Load was cancelled.")

    _call_migration_progress(
        progress_callback,
        "restore",
        100.0,
        byte_goal,
        byte_goal,
        progress_context or "restore complete",
        chunks_done=chunk_state["total"],
        chunks_total=chunk_state["total"],
    )


def _run_mysql_restore_via_pymysql(
    target: MysqlEndpoint,
    sql_file: Path,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    restore_goal_bytes: Optional[int] = None,
    restore_time_goal_sec: Optional[float] = None,
    progress_context: str = "",
    disable_foreign_key_checks: bool = False,
) -> None:
    """Load dump.sql using pymysql (required for Entra — bundled mysql.exe lacks auth plugins)."""
    sql_file = Path(sql_file)
    # The worker reports completed SQL directly. Polling information_schema
    # every two seconds opened hundreds of extra TLS/Entra connections.
    byte_goal = sql_file.stat().st_size

    with closing(_pymysql_connect(target, log=log)) as conn, conn.cursor() as cur:
        batch_limit = _restore_batch_limit_from_cursor(cur)
    chunks_total = _count_mysql_restore_batches(sql_file, batch_limit)
    chunk_state = {"done": 0, "total": chunks_total}
    log(
        "Restore via Python connector (Microsoft Entra — portable mysql client "
        f"cannot load Azure auth plugins on Windows). {chunks_total} load chunk(s) planned."
    )
    progress_bytes = [0]
    worker_err: List[BaseException] = []
    done = threading.Event()
    start = time.monotonic()

    def _notify_chunks(done_n: int, total_n: int) -> None:
        current = progress_bytes[0]
        pct = min(99.0, current * 100.0 / byte_goal) if byte_goal > 0 else 0.0
        if total_n > 0:
            pct = max(pct, min(99.0, done_n * 100.0 / total_n))
        detail = f"processed ~{_format_bytes(current)} / {_format_bytes(byte_goal)} of SQL"
        if progress_context:
            detail = f"{progress_context} | {detail}"
        _call_migration_progress(
            progress_callback,
            "restore",
            pct,
            current,
            byte_goal,
            detail,
            chunks_done=done_n,
            chunks_total=total_n,
        )

    chunk_state["notify"] = _notify_chunks

    def _worker() -> None:
        try:
            _pymysql_load_sql_file(
                target,
                sql_file,
                log,
                disable_foreign_key_checks=disable_foreign_key_checks,
                cancel=cancel,
                on_stmt_bytes=lambda n: progress_bytes.__setitem__(0, progress_bytes[0] + n),
                chunk_progress=chunk_state,
            )
        except BaseException as e:
            worker_err.append(e)
        finally:
            done.set()

    threading.Thread(target=_worker, daemon=True).start()
    last_log = start
    while not done.is_set():
        current = progress_bytes[0]
        pct = min(99.0, current * 100.0 / byte_goal) if byte_goal > 0 else 0.0
        chunks_done, chunks_total = chunk_state["done"], chunk_state["total"]
        if chunks_total > 0:
            pct = max(pct, min(99.0, chunks_done * 100.0 / chunks_total))
        elapsed = time.monotonic() - start
        detail = (
            f"processed ~{_format_bytes(current)} / {_format_bytes(byte_goal)} of SQL"
            if byte_goal > 0
            else "loading…"
        )
        if progress_context:
            detail = f"{progress_context} | {detail}"
        _call_migration_progress(
            progress_callback,
            "restore",
            pct,
            current,
            byte_goal,
            detail,
            chunks_done=chunks_done,
            chunks_total=chunks_total,
        )
        if time.monotonic() - last_log >= 40:
            log(f"Restore still running ({int(elapsed)}s elapsed) — {detail}")
            last_log = time.monotonic()
        done.wait(2.0)
    if cancel is not None and cancel.is_set():
        raise RuntimeError("Load was cancelled.")
    if worker_err:
        raise RuntimeError(f"mysql load failed: {worker_err[0]}") from worker_err[0]
    _call_migration_progress(
        progress_callback,
        "restore",
        100.0,
        byte_goal,
        byte_goal,
        progress_context or "restore complete",
        chunks_done=chunks_total,
        chunks_total=chunks_total,
    )


def run_mysql_restore(
    target: MysqlEndpoint,
    sql_file: Path,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    restore_goal_bytes: Optional[int] = None,
    restore_time_goal_sec: Optional[float] = None,
    source_database: Optional[str] = None,
    disable_foreign_key_checks: bool = False,
) -> None:
    sql_file = Path(sql_file)
    if not sql_file.is_file():
        raise ValueError(f"SQL dump not found: {sql_file}")
    remap_mysql_dump_database(
        sql_file,
        (source_database or "").strip(),
        target.database.strip(),
        log,
    )
    tgt_auth = (target.auth or "sql").strip().lower()
    if tgt_auth in MYSQL_ENTRA_AUTHS:
        ctx = f"Target {target.database.strip()} @ {target.host.strip()}"
        _run_mysql_restore_via_pymysql(
            target,
            sql_file,
            log,
            cancel=cancel,
            progress_callback=progress_callback,
            restore_goal_bytes=restore_goal_bytes,
            restore_time_goal_sec=restore_time_goal_sec,
            progress_context=ctx,
            disable_foreign_key_checks=disable_foreign_key_checks,
        )
        return

    exe = find_mysql_cli_exe()
    if not exe:
        raise RuntimeError(install_instructions())
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_mysql_load_") as tmp:
        defaults = Path(tmp) / "client.cnf"
        _write_defaults_file(defaults, "client", target, log=log)
        target = materialize_mysql_endpoint(target, log=log)
        db = target.database.strip()
        source_path = _mysql_client_source_path(sql_file)
        load_sql = f"source {source_path}"
        if disable_foreign_key_checks:
            load_sql = f"SET FOREIGN_KEY_CHECKS=0; {load_sql}"
        cmd = [
            exe,
            f"--defaults-extra-file={defaults}",
            db,
            "-e",
            load_sql,
        ]
        if target.use_ssl:
            cmd.append("--ssl")
        dump_bytes = int(sql_file.stat().st_size)
        baseline_dest = estimate_mysql_database_bytes(target)
        byte_goal = int(restore_goal_bytes or 0)
        if byte_goal <= 0:
            byte_goal = dump_bytes
        if baseline_dest > 0 and byte_goal > baseline_dest:
            byte_goal = byte_goal - baseline_dest
        byte_goal = max(byte_goal, dump_bytes)

        def _dest_delta_bytes() -> int:
            now = estimate_mysql_database_bytes(target)
            return max(0, now - baseline_dest)

        time_goal = float(restore_time_goal_sec or 0)
        if time_goal <= 0:
            time_goal = _restore_time_goal_seconds(dump_bytes)

        log(f"Running: {_redact_cmd(cmd)}")
        log(
            f"Restore in progress — mysql client loading {sql_file.name} ({_format_bytes(dump_bytes)}) "
            f"into `{db}` on {target.host.strip()}…"
        )
        rc = _stream_process(
            cmd,
            env,
            log,
            cancel,
            progress_paths=[sql_file],
            quiet_stdout=True,
            discard_pipe_stdout=True,
            progress_phase="restore",
            byte_goal=byte_goal,
            byte_measurer=_dest_delta_bytes,
            progress_callback=progress_callback,
            progress_time_goal_sec=time_goal,
            progress_context=f"Target {db} @ {target.host.strip()}",
        )
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Load was cancelled.")
        if rc != 0:
            raise RuntimeError(f"mysql load failed (exit code {rc}).")


def run_mydumper(
    source: MysqlEndpoint,
    output_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    size_goal_bytes: Optional[int] = None,
) -> Path:
    exe = find_mydumper_exe(override=opts.mydumper_exe or None)
    if not exe:
        return run_mysqldump(
            source,
            output_dir,
            opts,
            log,
            cancel=cancel,
            progress_callback=progress_callback,
            size_goal_bytes=size_goal_bytes,
        )
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_mydumper_") as tmp:
        defaults = Path(tmp) / "mydumper.cnf"
        _write_defaults_file(defaults, "mydumper", source, log=log)
        cmd = _build_mydumper_cmd(exe, source, output_dir, opts, defaults)
        log(f"Running: {_redact_cmd(cmd)}")
        goal = int(size_goal_bytes or 0) or estimate_mysql_database_bytes(source)
        rc = _stream_process(
            cmd,
            env,
            log,
            cancel,
            progress_paths=[output_dir],
            progress_phase="backup",
            byte_goal=goal,
            progress_callback=progress_callback,
            progress_time_goal_sec=_transfer_time_goal_seconds(goal),
            progress_context=f"Source {source.database.strip()} @ {source.host.strip()}",
        )
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Mydumper was cancelled.")
        if rc != 0:
            raise RuntimeError(f"mydumper failed (exit code {rc}).")
    return output_dir


def run_myloader(
    target: MysqlEndpoint,
    input_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
    restore_goal_bytes: Optional[int] = None,
    restore_time_goal_sec: Optional[float] = None,
    source_database: Optional[str] = None,
    disable_foreign_key_checks: bool = False,
) -> None:
    input_dir = Path(input_dir)
    if not input_dir.is_dir():
        raise ValueError(f"Dump directory does not exist: {input_dir}")
    sql_file = input_dir / "dump.sql"
    tgt_auth = (target.auth or "sql").strip().lower()
    src_db = (source_database or "").strip()
    tgt_db = target.database.strip()
    if src_db and tgt_db and src_db.lower() != tgt_db.lower():
        remap_mydumper_artifact_database(input_dir, src_db, tgt_db, log)

    if tgt_auth in MYSQL_ENTRA_AUTHS:
        if _is_mydumper_artifact_dir(input_dir):
            ctx = f"Target {tgt_db} @ {target.host.strip()}"
            _run_mydumper_restore_via_pymysql(
                target,
                input_dir,
                opts,
                log,
                cancel=cancel,
                progress_callback=progress_callback,
                restore_goal_bytes=restore_goal_bytes,
                restore_time_goal_sec=restore_time_goal_sec,
                progress_context=ctx,
                disable_foreign_key_checks=True,
            )
            return
        if sql_file.is_file():
            run_mysql_restore(
                target,
                sql_file,
                log,
                cancel=cancel,
                progress_callback=progress_callback,
                restore_goal_bytes=restore_goal_bytes,
                restore_time_goal_sec=restore_time_goal_sec,
                source_database=source_database,
                disable_foreign_key_checks=disable_foreign_key_checks,
            )
            return
        raise RuntimeError(
            "Microsoft Entra restore requires a mydumper dump folder or dump.sql."
        )

    if sql_file.is_file() and not _is_mydumper_artifact_dir(input_dir):
        run_mysql_restore(
            target,
            sql_file,
            log,
            cancel=cancel,
            progress_callback=progress_callback,
            restore_goal_bytes=restore_goal_bytes,
            restore_time_goal_sec=restore_time_goal_sec,
            source_database=source_database,
            disable_foreign_key_checks=disable_foreign_key_checks,
        )
        return

    exe = find_myloader_exe(override=opts.myloader_exe or None)
    if not exe:
        if sql_file.is_file():
            run_mysql_restore(
                target,
                sql_file,
                log,
                cancel=cancel,
                progress_callback=progress_callback,
                restore_goal_bytes=restore_goal_bytes,
                restore_time_goal_sec=restore_time_goal_sec,
                source_database=source_database,
                disable_foreign_key_checks=disable_foreign_key_checks,
            )
            return
        raise RuntimeError(install_instructions())

    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_myloader_") as tmp:
        defaults = Path(tmp) / "myloader.cnf"
        _write_defaults_file(defaults, "myloader", target, log=log)
        cmd = _build_myloader_cmd(exe, target, input_dir, opts, defaults)
        log(f"Running: {_redact_cmd(cmd)}")
        dump_bytes = int(sql_file.stat().st_size) if sql_file.is_file() else _path_progress_size(input_dir)
        baseline_dest = estimate_mysql_database_bytes(target)
        goal = int(restore_goal_bytes or 0) or dump_bytes
        if baseline_dest > 0 and goal > baseline_dest:
            goal = goal - baseline_dest
        goal = max(goal, dump_bytes)

        def _dest_delta() -> int:
            return max(0, estimate_mysql_database_bytes(target) - baseline_dest)

        time_goal = float(restore_time_goal_sec or 0)
        if time_goal <= 0:
            time_goal = _restore_time_goal_seconds(dump_bytes)

        rc = _stream_process(
            cmd,
            env,
            log,
            cancel,
            progress_paths=[input_dir],
            progress_phase="restore",
            byte_goal=goal,
            byte_measurer=_dest_delta,
            progress_callback=progress_callback,
            progress_time_goal_sec=time_goal,
            progress_context=f"Target {target.database.strip()} @ {target.host.strip()}",
        )
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Myloader was cancelled.")
        if rc != 0:
            raise RuntimeError(f"myloader failed (exit code {rc}).")


def _quote_mysql_table(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


@dataclass
class MysqlTableDependencies:
    """Foreign-key relationships for one table in a schema (database)."""

    table: str
    schema: str
    references: List[Tuple[str, str]]  # (referenced_table, constraint_name)
    referenced_by: List[Tuple[str, str]]  # (child_table, constraint_name)


def analyze_mysql_table_dependencies(
    ep: MysqlEndpoint,
    table: str,
    *,
    schema: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
) -> MysqlTableDependencies:
    """List incoming/outgoing FK dependencies from information_schema."""
    import pymysql

    tbl = (table or "").strip()
    if "." in tbl:
        parts = tbl.split(".")
        if not (schema or "").strip() and len(parts) >= 2:
            schema = parts[0].strip()
        tbl = parts[-1].strip()
    schema = (schema or ep.database or "").strip()
    ep = materialize_mysql_endpoint(ep, log=log)
    ssl = {"ssl": {}} if ep.use_ssl else None
    conn = pymysql.connect(
        host=ep.host.strip(),
        port=int(ep.port),
        user=ep.user.strip(),
        password=ep.password or "",
        database=schema,
        connect_timeout=60,
        charset="utf8mb4",
        ssl=ssl,
    )
    refs: List[Tuple[str, str]] = []
    refby: List[Tuple[str, str]] = []
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT REFERENCED_TABLE_NAME, CONSTRAINT_NAME
                FROM information_schema.KEY_COLUMN_USAGE
                WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
                  AND REFERENCED_TABLE_NAME IS NOT NULL
                GROUP BY REFERENCED_TABLE_NAME, CONSTRAINT_NAME
                ORDER BY REFERENCED_TABLE_NAME
                """,
                (schema, tbl),
            )
            for row in cur.fetchall():
                refs.append((str(row[0]), str(row[1])))
            cur.execute(
                """
                SELECT TABLE_NAME, CONSTRAINT_NAME
                FROM information_schema.KEY_COLUMN_USAGE
                WHERE REFERENCED_TABLE_SCHEMA = %s AND REFERENCED_TABLE_NAME = %s
                GROUP BY TABLE_NAME, CONSTRAINT_NAME
                ORDER BY TABLE_NAME
                """,
                (schema, tbl),
            )
            for row in cur.fetchall():
                refby.append((str(row[0]), str(row[1])))
    finally:
        conn.close()
    return MysqlTableDependencies(
        table=tbl, schema=schema, references=refs, referenced_by=refby
    )


def format_mysql_table_dependencies_report(
    source: MysqlTableDependencies,
    target: MysqlTableDependencies,
) -> str:
    lines: List[str] = []

    def block(title: str, deps: MysqlTableDependencies) -> None:
        lines.append(f"{title} (`{deps.schema}`.`{deps.table}`):")
        if deps.references:
            lines.append("  References (this table depends on):")
            for other, cname in deps.references:
                lines.append(f"    - {other}  ({cname})")
        else:
            lines.append("  References: none")
        if deps.referenced_by:
            lines.append("  Referenced by (other tables depend on this):")
            for child, cname in deps.referenced_by:
                lines.append(f"    - {child}  ({cname})")
        else:
            lines.append("  Referenced by: none")

    block("Source", source)
    block("Target", target)
    if target.referenced_by:
        lines.append(
            "Note: DROP on target may fail unless foreign_key_checks is disabled "
            "during restore; child tables may briefly be inconsistent."
        )
    if source.references or target.references:
        lines.append(
            "Note: Ensure parent tables exist and match on target before/after reload."
        )
    return "\n".join(lines)


def _mysql_table_row_count(
    ep: MysqlEndpoint,
    table: str,
    *,
    schema: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
) -> int:
    import pymysql

    tbl = (table or "").strip()
    if "." in tbl:
        parts = tbl.split(".")
        if not (schema or "").strip() and len(parts) >= 2:
            schema = parts[0].strip()
        tbl = parts[-1].strip()
    db = (schema or ep.database or "").strip()
    ep = materialize_mysql_endpoint(ep, log=log)
    ssl = {"ssl": {}} if ep.use_ssl else None
    conn = pymysql.connect(
        host=ep.host.strip(),
        port=int(ep.port),
        user=ep.user.strip(),
        password=ep.password or "",
        database=db,
        connect_timeout=60,
        read_timeout=120,
        write_timeout=120,
        charset="utf8mb4",
        ssl=ssl,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {_quote_mysql_table(tbl)}")
            row = cur.fetchone()
            return int(row[0]) if row and row[0] is not None else 0
    finally:
        conn.close()


def _mysql_analyze_table(
    ep: MysqlEndpoint,
    table: str,
    *,
    schema: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
) -> None:
    tbl = (table or "").strip()
    if "." in tbl:
        parts = tbl.split(".")
        if not (schema or "").strip() and len(parts) >= 2:
            schema = parts[0].strip()
        tbl = parts[-1].strip()
    db = (schema or ep.database or "").strip()
    use_ep = ep if db == (ep.database or "").strip() else replace(ep, database=db)
    try:
        conn = _pymysql_connect(use_ep, log=log)
        try:
            with conn.cursor() as cur:
                cur.execute(f"ANALYZE TABLE {_quote_mysql_table(tbl)}")
        finally:
            conn.close()
    except Exception as e:
        if log:
            log(f"Note: ANALYZE TABLE skipped ({e})")


def run_mysql_table_remigration(
    source: MysqlEndpoint,
    target: MysqlEndpoint,
    table: str,
    work_dir: Path,
    log: Callable[[str], None],
    *,
    source_schema: Optional[str] = None,
    dest_schema: Optional[str] = None,
    dest_table: Optional[str] = None,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
) -> Path:
    """Dump one table from source and load into target (logical re-migrate)."""
    tbl = (table or "").strip()
    if not tbl:
        raise ValueError("Table name is required.")
    if "." in tbl:
        parts = tbl.split(".")
        if not (source_schema or "").strip() and len(parts) >= 2:
            source_schema = parts[0].strip()
        tbl = parts[-1].strip()
    src_db = (source_schema or source.database or "").strip()
    dest_db = (dest_schema or target.database or "").strip()
    dest_tbl = (dest_table or tbl).strip()
    dump_source = source if src_db == (source.database or "").strip() else replace(
        source, database=src_db
    )
    load_target = target if dest_db == (target.database or "").strip() else replace(
        target, database=dest_db
    )
    safe = re.sub(r"[^\w\-.]+", "_", dest_tbl)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out = Path(work_dir) / f"remigrate_{safe}_{stamp}"
    opts = MydumperOptions(
        routines=False,
        triggers=True,
        events=False,
        table_regex=f"^{re.escape(tbl)}$",
        tables=(tbl,),
    )
    log(
        f"=== Re-migrate `{src_db}`.`{tbl}` -> `{dest_db}`.`{dest_tbl}` "
        f"({dump_source.host} -> {load_target.host}) ==="
    )
    if src_db.lower() != (source.database or "").strip().lower():
        log(
            f"Dump uses schema/database `{src_db}` (validation table schema), "
            f"not only the connection default `{source.database}`."
        )
    try:
        src_deps = analyze_mysql_table_dependencies(
            dump_source, tbl, schema=src_db, log=log
        )
        tgt_deps = analyze_mysql_table_dependencies(
            load_target, dest_tbl, schema=dest_db, log=log
        )
        dep_report = format_mysql_table_dependencies_report(src_deps, tgt_deps)
        for line in dep_report.splitlines():
            log(line)
    except Exception as e:
        log(f"Dependency analysis skipped: {e}")
    if progress_callback:
        _call_migration_progress(
            progress_callback,
            "backup",
            0,
            0,
            0,
            f"Table `{tbl}` — starting backup…",
        )
    run_mydumper(
        dump_source,
        out,
        opts,
        log,
        cancel=cancel,
        progress_callback=progress_callback,
    )
    if cancel is not None and cancel.is_set():
        raise RuntimeError("Re-migrate cancelled after dump.")
    sql_file = out / "dump.sql"
    if dest_tbl.lower() != tbl.lower() and sql_file.is_file():
        remap_mysql_dump_table_name(sql_file, tbl, dest_tbl, log)
    run_myloader(
        load_target,
        out,
        opts,
        log,
        cancel=cancel,
        progress_callback=progress_callback,
        source_database=src_db,
        disable_foreign_key_checks=True,
    )
    _mysql_analyze_table(dump_source, tbl, schema=src_db, log=log)
    _mysql_analyze_table(load_target, dest_tbl, schema=dest_db, log=log)
    try:
        src_rows = _mysql_table_row_count(
            dump_source, tbl, schema=src_db, log=log
        )
        tgt_rows = _mysql_table_row_count(
            load_target, dest_tbl, schema=dest_db, log=log
        )
        log(
            f"After re-migrate — `{src_db}`.`{tbl}` vs `{dest_db}`.`{dest_tbl}`: "
            f"source {src_rows:,}, target {tgt_rows:,} (exact COUNT(*))."
        )
        if tgt_rows != src_rows:
            log(
                "Warning: row counts differ after re-migrate. If validation still mismatches, "
                "re-run row count with 'Use exact COUNT(*)' or check row-by-row differences "
                "(checksums, triggers, or filters)."
            )
    except Exception as e:
        log(f"Could not verify row counts after re-migrate: {e}")
    if progress_callback:
        _call_migration_progress(
            progress_callback,
            "done",
            100,
            1,
            1,
            f"Table `{tbl}` re-migrated.",
        )
    log(f"Re-migrate complete for table `{tbl}`.")
    return out


def default_dump_dir(base: Path, database: str) -> Path:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_db = re.sub(r"[^\w\-.]+", "_", database or "db")
    return Path(base) / f"mydumper_{safe_db}_{stamp}"


def run_full_migration(
    source: MysqlEndpoint,
    target: MysqlEndpoint,
    work_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    dump_dir: Optional[Path] = None,
    cancel: Optional[threading.Event] = None,
    progress_callback: Optional[MigrationProgressFn] = None,
) -> Path:
    if progress_callback:
        _call_migration_progress(
            progress_callback,
            "preflight",
            0,
            0,
            0,
            "Checking tools and estimating source size…",
        )
    est = estimate_mysql_database_bytes(source)
    if progress_callback and est > 0:
        _call_migration_progress(
            progress_callback,
            "preflight",
            100,
            est,
            est,
            f"Estimated size on source: {_format_bytes(est)}",
        )
    out = dump_dir or default_dump_dir(work_dir, source.database)
    log(
        f"=== Migration plan: `{source.database.strip()}` @ {source.host.strip()} "
        f"  ->  `{target.database.strip()}` @ {target.host.strip()} ==="
    )
    log(f"Dump output folder: {out}")
    backup_t0 = time.monotonic()
    run_mydumper(
        source,
        out,
        opts,
        log,
        cancel=cancel,
        progress_callback=progress_callback,
        size_goal_bytes=est or None,
    )
    backup_elapsed = time.monotonic() - backup_t0
    if cancel is not None and cancel.is_set():
        raise RuntimeError("Cancelled after dump.")
    log("Loading into target…")
    goal = est or estimate_mysql_database_bytes(source)
    dump_file = out / "dump.sql"
    dump_sz = int(dump_file.stat().st_size) if dump_file.is_file() else 0
    restore_time_goal = _restore_time_goal_seconds(dump_sz, backup_elapsed)
    run_myloader(
        target,
        out,
        opts,
        log,
        cancel=cancel,
        progress_callback=progress_callback,
        restore_goal_bytes=goal or None,
        restore_time_goal_sec=restore_time_goal,
        source_database=source.database,
    )
    if progress_callback:
        _call_migration_progress(
            progress_callback,
            "done",
            100.0,
            goal,
            goal or 1,
            "Migration finished.",
        )
    return out