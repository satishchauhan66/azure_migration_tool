# Author: Satish Chauhan

"""MariaDB/MySQL logical migration via mydumper and myloader."""

from __future__ import annotations

import re
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, List, Optional, Tuple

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


@dataclass
class MysqlEndpoint:
    host: str
    port: int
    user: str
    password: str
    database: str
    use_ssl: bool = False


@dataclass
class MydumperOptions:
    threads: int = 4
    compress: bool = True
    less_locking: bool = True
    routines: bool = True
    triggers: bool = True
    events: bool = True
    table_regex: str = ""
    mydumper_exe: str = ""
    myloader_exe: str = ""


def _write_defaults_file(path: Path, section: str, ep: MysqlEndpoint) -> None:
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


def test_mysql_endpoint(ep: MysqlEndpoint, *, timeout: int = 30) -> Tuple[bool, str]:
    """Return (ok, message) using pymysql or mariadb connector."""
    errors: List[str] = []
    try:
        import mariadb

        kwargs = {
            "host": ep.host.strip(),
            "port": int(ep.port),
            "user": ep.user.strip(),
            "password": ep.password or "",
            "database": ep.database.strip(),
            "connect_timeout": int(timeout),
        }
        conn = mariadb.connect(**kwargs)
        cur = conn.cursor()
        cur.execute("SELECT VERSION()")
        row = cur.fetchone()
        cur.close()
        conn.close()
        ver = row[0] if row else "unknown"
        return True, f"Connected (mariadb connector). Server version: {ver}"
    except ImportError:
        errors.append("mariadb package not installed")
    except Exception as e:
        errors.append(f"mariadb: {e}")

    try:
        import pymysql

        ssl = None
        if ep.use_ssl:
            ssl = {"ssl": {}}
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
        ver = row[0] if row else "unknown"
        return True, f"Connected (pymysql). Server version: {ver}"
    except ImportError:
        errors.append("pymysql package not installed")
    except Exception as e:
        errors.append(f"pymysql: {e}")

    return False, "Failed to connect.\n" + "\n".join(errors)


def get_server_version(ep: MysqlEndpoint, *, timeout: int = 30) -> str:
    """Return SERVER VERSION() string or empty."""
    try:
        import mariadb

        conn = mariadb.connect(
            host=ep.host.strip(),
            port=int(ep.port),
            user=ep.user.strip(),
            password=ep.password or "",
            database=ep.database.strip(),
            connect_timeout=int(timeout),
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

    ok_src, msg_src = test_mysql_endpoint(source)
    lines.append(f"Source: {'OK' if ok_src else 'FAIL'} — {msg_src}")

    ok_tgt = True
    if test_target and target is not None:
        ok_tgt, msg_tgt = test_mysql_endpoint(target)
        lines.append(f"Target: {'OK' if ok_tgt else 'FAIL'} — {msg_tgt}")

    tools_ok = migration_engine_ready()
    return tools_ok and ok_src and (not test_target or target is None or ok_tgt), lines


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
        f"--threads={max(1, int(opts.threads))}",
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
        f"--threads={max(1, int(opts.threads))}",
        "--verbose=2",
        "--overwrite-tables",
    ]
    if ep.use_ssl:
        cmd.append("--ssl")
    return cmd


STATUS_HEARTBEAT_SEC = 40


def _format_bytes(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024**2:
        return f"{n / 1024:.1f} KiB"
    if n < 1024**3:
        return f"{n / 1024**2:.1f} MiB"
    return f"{n / 1024**3:.2f} GiB"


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


def _monitor_running_process(
    proc: subprocess.Popen,
    log: Callable[[str], None],
    cancel: Optional[threading.Event],
    *,
    progress_paths: Optional[List[Path]] = None,
    heartbeat_sec: int = STATUS_HEARTBEAT_SEC,
    quiet_stdout: bool = False,
) -> int:
    def _drain_stdout() -> None:
        out = proc.stdout
        if out is None:
            return
        try:
            for line in out:
                text = line.rstrip()
                if text and _stdout_line_visible(text, quiet_stdout=quiet_stdout):
                    log(text)
        except (ValueError, OSError):
            pass

    reader = threading.Thread(target=_drain_stdout, daemon=True)
    reader.start()
    start = time.monotonic()
    try:
        while proc.poll() is None:
            if cancel is not None and cancel.is_set():
                proc.terminate()
                log("Cancelled — terminating process...")
                break
            elapsed = int(time.monotonic() - start)
            msg = f"Still running ({elapsed // 60}m {elapsed % 60}s elapsed)"
            extra = _progress_status_line(progress_paths)
            if extra:
                msg += f" — {extra}"
            log(msg)
            for _ in range(max(1, heartbeat_sec)):
                if proc.poll() is not None:
                    break
                if cancel is not None and cancel.is_set():
                    break
                time.sleep(1)
        proc.wait()
    finally:
        if proc.stdout is not None:
            try:
                proc.stdout.close()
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
) -> int:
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
    )


def run_mysqldump(
    source: MysqlEndpoint,
    output_dir: Path,
    opts: MydumperOptions,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
) -> Path:
    version = get_server_version(source)
    if version:
        log(f"Source server version: {version}")
    if version and needs_legacy_mysqldump(version) and not find_legacy_mysqldump_exe():
        log("Installing legacy MariaDB client for this server version…")
        ok, msg = ensure_legacy_mariadb_client_python(log=log)
        if not ok:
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
        _write_defaults_file(defaults, "client", source)
        db = source.database.strip()

        def _build_cmd(*, routines: bool, triggers: bool, events: bool) -> List[str]:
            command = [
                exe,
                f"--defaults-extra-file={defaults}",
                "--single-transaction",
                "--databases",
                db,
                f"--result-file={sql_file}",
            ]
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
            rc = _stream_process(
                cmd,
                env,
                log,
                cancel,
                progress_paths=[sql_file],
                quiet_stdout=True,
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


def run_mysql_restore(
    target: MysqlEndpoint,
    sql_file: Path,
    log: Callable[[str], None],
    *,
    cancel: Optional[threading.Event] = None,
) -> None:
    exe = find_mysql_cli_exe()
    if not exe:
        raise RuntimeError(install_instructions())
    sql_file = Path(sql_file)
    if not sql_file.is_file():
        raise ValueError(f"SQL dump not found: {sql_file}")
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_mysql_load_") as tmp:
        defaults = Path(tmp) / "client.cnf"
        _write_defaults_file(defaults, "client", target)
        cmd = [
            exe,
            f"--defaults-extra-file={defaults}",
            target.database.strip(),
        ]
        if target.use_ssl:
            cmd.append("--ssl")
        log(f"Running: {_redact_cmd(cmd)} < {sql_file.name}")
        with sql_file.open("r", encoding="utf-8", errors="replace") as dump_in:
            proc = popen_silent(
                cmd,
                stdin=dump_in,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
            )
            rc = _monitor_running_process(
                proc,
                log,
                cancel,
                progress_paths=[sql_file],
                quiet_stdout=False,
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
) -> Path:
    exe = find_mydumper_exe(override=opts.mydumper_exe or None)
    if not exe:
        return run_mysqldump(source, output_dir, opts, log, cancel=cancel)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_mydumper_") as tmp:
        defaults = Path(tmp) / "mydumper.cnf"
        _write_defaults_file(defaults, "mydumper", source)
        cmd = _build_mydumper_cmd(exe, source, output_dir, opts, defaults)
        log(f"Running: {_redact_cmd(cmd)}")
        rc = _stream_process(cmd, env, log, cancel, progress_paths=[output_dir])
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
) -> None:
    input_dir = Path(input_dir)
    if not input_dir.is_dir():
        raise ValueError(f"Dump directory does not exist: {input_dir}")
    sql_file = input_dir / "dump.sql"
    if sql_file.is_file() and not _is_mydumper_artifact_dir(input_dir):
        run_mysql_restore(target, sql_file, log, cancel=cancel)
        return

    exe = find_myloader_exe(override=opts.myloader_exe or None)
    if not exe:
        if sql_file.is_file():
            run_mysql_restore(target, sql_file, log, cancel=cancel)
            return
        raise RuntimeError(install_instructions())
    env = prepare_mydumper_env()

    with tempfile.TemporaryDirectory(prefix="amt_myloader_") as tmp:
        defaults = Path(tmp) / "myloader.cnf"
        _write_defaults_file(defaults, "myloader", target)
        cmd = _build_myloader_cmd(exe, target, input_dir, opts, defaults)
        log(f"Running: {_redact_cmd(cmd)}")
        rc = _stream_process(cmd, env, log, cancel, progress_paths=[input_dir])
        if cancel is not None and cancel.is_set():
            raise RuntimeError("Myloader was cancelled.")
        if rc != 0:
            raise RuntimeError(f"myloader failed (exit code {rc}).")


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
) -> Path:
    out = dump_dir or default_dump_dir(work_dir, source.database)
    log(f"Dump output folder: {out}")
    run_mydumper(source, out, opts, log, cancel=cancel)
    if cancel is not None and cancel.is_set():
        raise RuntimeError("Cancelled after dump.")
    log("Loading into target…")
    run_myloader(target, out, opts, log, cancel=cancel)
    return out