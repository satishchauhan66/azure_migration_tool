# Author: Satish Chauhan
"""Daily scheduled remigration from saved prerequisite rows (Windows Task Scheduler)."""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple
from uuid import uuid4

_RUN_LOCK_STALE = timedelta(hours=12)
_RUN_STAGGER_MINUTES = 10
_LOGON_SKIP_IF_TASK_WITHIN = timedelta(hours=12)

logger = logging.getLogger(__name__)

CONFIG_NAME = "scheduled_migration.json"
LOG_NAME = "scheduled_migration.log"
TASK_FOLDER = r"AzureMigrationTool"
TASK_RECURRING = TASK_FOLDER + r"\ScheduledRemigration"
TASK_DAILY_LEGACY = TASK_FOLDER + r"\DailyRemigration"
TASK_LOGON = TASK_FOLDER + r"\RemigrationAtLogon"
_LOGON_RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"
_LOGON_RUN_VALUE = "AzureMigrationTool_ScheduledRemigration"

_DEFAULT_TIME = "02:00"
_SCHEDULE_FREQUENCIES = frozenset({"hourly", "daily", "weekly"})
_WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")


def _config_dir() -> Path:
    try:
        from gui.utils.server_config import CONFIG_DIR, ensure_config_dir
    except ImportError:
        from azure_migration_tool.gui.utils.server_config import CONFIG_DIR, ensure_config_dir
    ensure_config_dir()
    return CONFIG_DIR


def config_path() -> Path:
    return _config_dir() / CONFIG_NAME


def log_path() -> Path:
    import os

    base = Path(os.environ.get("APPDATA", str(Path.home())))
    folder = base / "AzureMigrationTool"
    folder.mkdir(parents=True, exist_ok=True)
    return folder / LOG_NAME


def default_schedule_from_config(cfg: Dict[str, Any]) -> Dict[str, str]:
    return {
        "schedule_frequency": _normalize_frequency(
            str(cfg.get("default_schedule_frequency") or cfg.get("schedule_frequency") or "daily")
        ),
        "schedule_time": _normalize_time(
            str(cfg.get("default_schedule_time") or cfg.get("daily_time") or _DEFAULT_TIME)
        ),
        "schedule_weekly_day": _normalize_weekly_day(
            str(cfg.get("default_weekly_day") or cfg.get("weekly_day") or "MON")
        ),
    }


def ensure_row_schedule(row: Dict[str, Any], defaults: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """Ensure per-row schedule fields exist (each DB can have its own timing)."""
    d = defaults or {}
    out = dict(row)
    sid = (out.get("schedule_id") or "").strip()
    if not sid:
        out["schedule_id"] = uuid4().hex[:12]
    if "schedule_enabled" not in out:
        out["schedule_enabled"] = True
    out["schedule_frequency"] = _normalize_frequency(
        str(out.get("schedule_frequency") or d.get("schedule_frequency") or "daily")
    )
    out["schedule_time"] = _normalize_time(
        str(out.get("schedule_time") or d.get("schedule_time") or _DEFAULT_TIME)
    )
    out["schedule_weekly_day"] = _normalize_weekly_day(
        str(out.get("schedule_weekly_day") or d.get("schedule_weekly_day") or "MON")
    )
    if "schedule_customized" not in out:
        out["schedule_customized"] = False
    return out


def apply_panel_defaults_to_rows(cfg: Dict[str, Any], *, all_rows: bool = False) -> int:
    """Copy panel default frequency/time onto rows before Register."""
    defaults = default_schedule_from_config(cfg)
    updated = 0
    for row in cfg.get("rows") or []:
        if not row.get("schedule_enabled", True):
            continue
        if not all_rows and row.get("schedule_customized"):
            continue
        row["schedule_frequency"] = defaults["schedule_frequency"]
        row["schedule_time"] = defaults["schedule_time"]
        row["schedule_weekly_day"] = defaults["schedule_weekly_day"]
        row["schedule_customized"] = False
        row.pop("schedule_registered_time", None)
        row.pop("schedule_registered_frequency", None)
        updated += 1
    return updated


def normalize_config_rows(cfg: Dict[str, Any]) -> None:
    defaults = default_schedule_from_config(cfg)
    rows = cfg.get("rows") or []
    cfg["rows"] = [ensure_row_schedule(r, defaults) for r in rows]


def row_log_name(row: Dict[str, Any]) -> str:
    """Distinct log/UI name (label alone is often duplicated across rows)."""
    label = str(row.get("row_label") or "").strip()
    db = str(row.get("src_db") or "").strip()
    if label and db and label.casefold() != db.casefold():
        return f"{label} [{db}]"
    return db or label or "?"


def _run_lock_path() -> Path:
    return log_path().parent / "scheduled_migration.lock"


def _lock_is_stale(path: Path) -> bool:
    try:
        text = path.read_text(encoding="utf-8").splitlines()
        if len(text) < 2:
            return True
        started = datetime.fromisoformat(text[1].strip().replace("Z", "+00:00"))
        if datetime.now(timezone.utc) - started > _RUN_LOCK_STALE:
            return True
        if sys.platform == "win32":
            import ctypes

            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(0x1000, False, int(text[0].strip()))
            if not handle:
                return True
            kernel32.CloseHandle(handle)
            return False
        pid = int(text[0].strip())
        try:
            os.kill(pid, 0)
        except OSError:
            return True
        return False
    except (OSError, ValueError):
        return True


@contextmanager
def scheduled_run_lock() -> Iterator[bool]:
    """Process-wide lock so Task Scheduler, logon, and GUI do not overlap."""
    path = _run_lock_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    acquired = False
    try:
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        fd = os.open(str(path), flags)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(f"{os.getpid()}\n{datetime.now(timezone.utc).isoformat()}\n")
        acquired = True
    except FileExistsError:
        if _lock_is_stale(path):
            try:
                path.unlink(missing_ok=True)  # type: ignore[arg-type]
            except TypeError:
                try:
                    path.unlink()
                except OSError:
                    pass
            except OSError:
                pass
            try:
                fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(f"{os.getpid()}\n{datetime.now(timezone.utc).isoformat()}\n")
                acquired = True
            except OSError:
                acquired = False
    try:
        yield acquired
    finally:
        if acquired:
            try:
                path.unlink(missing_ok=True)  # type: ignore[arg-type]
            except (OSError, TypeError):
                try:
                    path.unlink()
                except OSError:
                    pass


def _stagger_time(base_time: str, index: int, *, step_minutes: int = _RUN_STAGGER_MINUTES) -> str:
    t = _normalize_time(base_time)
    h, m = int(t[:2]), int(t[3:5])
    total = (h * 60 + m + max(0, index) * step_minutes) % (24 * 60)
    return f"{total // 60:02d}:{total % 60:02d}"


def schedule_summary(row: Dict[str, Any]) -> str:
    if not row.get("schedule_enabled", True):
        return "disabled"
    freq = _normalize_frequency(
        str(row.get("schedule_registered_frequency") or row.get("schedule_frequency") or "daily")
    )
    t = _normalize_time(
        str(row.get("schedule_registered_time") or row.get("schedule_time") or _DEFAULT_TIME)
    )
    base_t = _normalize_time(str(row.get("schedule_time") or _DEFAULT_TIME))
    if freq == "weekly":
        day = _normalize_weekly_day(str(row.get("schedule_weekly_day") or "MON"))
        text = f"weekly {day} {t}"
    elif freq == "hourly":
        text = f"hourly @ {t}"
    else:
        text = f"daily {t}"
    if row.get("schedule_registered_time") and t != base_t:
        text += f" (base {base_t})"
    return text


def row_task_name(schedule_id: str) -> str:
    safe = re.sub(r"[^\w\-]+", "", (schedule_id or "").strip())[:24] or "row"
    return f"{TASK_FOLDER}\\Row_{safe}"


def load_config() -> Dict[str, Any]:
    path = config_path()
    if not path.is_file():
        return _default_config()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return _default_config()
        cfg = {**_default_config(), **data}
        normalize_config_rows(cfg)
        return cfg
    except Exception as exc:
        logger.warning("Could not load scheduled migration config: %s", exc)
        return _default_config()


def _default_config() -> Dict[str, Any]:
    return {
        "master_enabled": False,
        "schedule_frequency": "daily",
        "default_schedule_frequency": "daily",
        "weekly_day": "MON",
        "default_weekly_day": "MON",
        "daily_time": _DEFAULT_TIME,
        "default_schedule_time": _DEFAULT_TIME,
        "run_at_logon": True,
        "allow_drop_existing": False,
        "rows": [],
        "blob_defaults": {},
        "project_path": "",
        "last_run_utc": "",
        "last_run_status": "",
        "last_run_trigger": "",
        "tasks_registered": False,
        "tasks_registered_utc": "",
        "tasks_registered_detail": "",
    }


def save_config(cfg: Dict[str, Any]) -> bool:
    path = config_path()
    try:
        path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
        return True
    except OSError as exc:
        logger.warning("Could not save scheduled migration config: %s", exc)
        return False


def append_log(line: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    try:
        with open(log_path(), "a", encoding="utf-8") as f:
            f.write(f"[{ts}] {line}\n")
    except OSError:
        pass


def _normalize_time(text: str) -> str:
    raw = (text or "").strip()
    m = re.match(r"^(\d{1,2}):(\d{2})$", raw)
    if not m:
        return _DEFAULT_TIME
    h, mi = int(m.group(1)), int(m.group(2))
    if h < 0 or h > 23 or mi < 0 or mi > 59:
        return _DEFAULT_TIME
    return f"{h:02d}:{mi:02d}"


def _normalize_frequency(text: str) -> str:
    freq = (text or "daily").strip().lower()
    return freq if freq in _SCHEDULE_FREQUENCIES else "daily"


def _normalize_weekly_day(text: str) -> str:
    day = (text or "MON").strip().upper()[:3]
    if day in _WEEKDAYS:
        return day
    return "MON"


def _recurring_schtasks_args(frequency: str, run_time: str, weekly_day: str) -> List[str]:
    """Build /SC … args for the recurring Windows task (excludes /TN, /TR, /Create)."""
    t = _normalize_time(run_time)
    freq = _normalize_frequency(frequency)
    if freq == "hourly":
        return ["/SC", "HOURLY", "/MO", "1", "/ST", t]
    if freq == "weekly":
        return ["/SC", "WEEKLY", "/D", _normalize_weekly_day(weekly_day), "/ST", t]
    return ["/SC", "DAILY", "/ST", t]


def merge_rows_unique(
    existing: List[Dict[str, Any]],
    new_rows: List[Dict[str, Any]],
    *,
    schedule_defaults: Optional[Dict[str, str]] = None,
) -> List[Dict[str, Any]]:
    defaults = schedule_defaults or default_schedule_from_config(load_config())

    def key(r: Dict[str, Any]) -> Tuple[str, str, str, str]:
        return (
            (r.get("src_server") or "").strip().casefold(),
            (r.get("src_db") or "").strip().casefold(),
            (r.get("dest_server") or "").strip().casefold(),
            (r.get("dest_db") or "").strip().casefold(),
        )

    out = list(existing)
    seen = {key(r) for r in out}
    for row in new_rows:
        k = key(row)
        if k in seen:
            continue
        seen.add(k)
        out.append(ensure_row_schedule(dict(row), defaults))
    return out


def worker_repo_root() -> Path:
    """Repo root so `python -m azure_migration_tool.worker` works (package parent)."""
    return Path(__file__).resolve().parents[2].parent


def resolve_worker_launcher() -> Tuple[List[str], str]:
    """Return (argv prefix for subprocess, display string)."""
    if getattr(sys, "frozen", False):
        exe = str(Path(sys.executable).resolve())
        return [exe, "--scheduled-migration-run"], exe
    py = str(Path(sys.executable).resolve())
    return [
        py,
        "-m",
        "azure_migration_tool.worker",
        "scheduled-run",
    ], f"{py} -m azure_migration_tool.worker scheduled-run"


def _launcher_dir() -> Path:
    folder = log_path().parent / "task_launchers"
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def write_task_launcher_cmd(trigger: str, schedule_id: str = "") -> Path:
    """
    Task Scheduler often has no Start In folder; dev installs need cd to repo root.
    Frozen exe uses direct --scheduled-migration-run instead.
    """
    trig = (trigger or "manual").strip().lower()
    sid = (schedule_id or "").strip()
    name = f"row_{sid}.cmd" if sid else f"trigger_{trig}.cmd"
    path = _launcher_dir() / name
    if getattr(sys, "frozen", False):
        argv, _ = resolve_worker_launcher()
        parts = list(argv) + ["--trigger", trig]
        if sid:
            parts.extend(["--schedule-id", sid])
        line = " ".join(_quote_windows(p) for p in parts)
        body = f'@echo off\r\n{line}\r\nexit /b %ERRORLEVEL%\r\n'
    else:
        repo = worker_repo_root()
        py = str(Path(sys.executable).resolve())
        sid_part = f' --schedule-id {_quote_windows(sid)}' if sid else ""
        body = (
            "@echo off\r\n"
            f'cd /d {_quote_windows(str(repo))}\r\n'
            f'"{py}" -m azure_migration_tool.worker scheduled-run --trigger {trig}{sid_part}\r\n'
            "exit /b %ERRORLEVEL%\r\n"
        )
    path.write_text(body, encoding="utf-8")
    return path


def _quote_windows(arg: str) -> str:
    if not arg:
        return '""'
    if re.search(r'[\s"]', arg):
        return '"' + arg.replace('"', '\\"') + '"'
    return arg


def task_command_line(trigger: str, schedule_id: str = "") -> str:
    """Command for Registry Run (logon) and display; uses launcher .cmd when not frozen."""
    if getattr(sys, "frozen", False):
        argv, _ = resolve_worker_launcher()
        parts = list(argv) + ["--trigger", (trigger or "manual").strip().lower()]
        sid = (schedule_id or "").strip()
        if sid:
            parts.extend(["--schedule-id", sid])
        return " ".join(_quote_windows(p) for p in parts)
    cmd = write_task_launcher_cmd(trigger, schedule_id)
    return _quote_windows(str(cmd))


def task_scheduler_tr(trigger: str, schedule_id: str) -> str:
    """/TR argument for schtasks — always a reliable launcher path when possible."""
    cmd = write_task_launcher_cmd(trigger, schedule_id)
    return _quote_windows(str(cmd.resolve()))


def logon_startup_enabled() -> bool:
    """True when a current-user Run entry will start remigration at sign-in."""
    if sys.platform != "win32":
        return False
    import winreg

    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _LOGON_RUN_KEY, 0, winreg.KEY_READ) as key:
            winreg.QueryValueEx(key, _LOGON_RUN_VALUE)
        return True
    except OSError:
        return False


def enable_logon_startup() -> Tuple[bool, str]:
    """Register sign-in trigger via HKCU Run (avoids unstable schtasks ONLOGON on some PCs)."""
    if sys.platform != "win32":
        return False, "Sign-in startup is only supported on Windows."
    import winreg

    cmd = task_command_line("logon")
    try:
        with winreg.OpenKey(
            winreg.HKEY_CURRENT_USER,
            _LOGON_RUN_KEY,
            0,
            winreg.KEY_SET_VALUE,
        ) as key:
            winreg.SetValueEx(key, _LOGON_RUN_VALUE, 0, winreg.REG_SZ, cmd)
    except OSError as exc:
        return False, f"Could not write sign-in startup entry: {exc}"
    return True, "Registered sign-in startup (Current User Run / Startup)."


def disable_logon_startup() -> None:
    if sys.platform != "win32":
        return
    import winreg

    try:
        with winreg.OpenKey(
            winreg.HKEY_CURRENT_USER,
            _LOGON_RUN_KEY,
            0,
            winreg.KEY_SET_VALUE,
        ) as key:
            winreg.DeleteValue(key, _LOGON_RUN_VALUE)
    except OSError:
        pass


def _schtasks_run(args: List[str]) -> Tuple[bool, str]:
    try:
        proc = subprocess.run(
            ["schtasks", *args],
            capture_output=True,
            text=True,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, str(exc)
    out = (proc.stdout or "") + (proc.stderr or "")
    if proc.returncode != 0:
        return False, out.strip() or f"schtasks exit {proc.returncode}"
    return True, out.strip()


def task_exists(task_name: str) -> bool:
    ok, _ = _schtasks_run(["/Query", "/TN", task_name])
    return ok


def _delete_legacy_tasks() -> None:
    for tn in (TASK_RECURRING, TASK_DAILY_LEGACY, TASK_LOGON):
        _schtasks_run(["/Delete", "/TN", tn, "/F"])


def register_windows_tasks() -> Tuple[bool, str]:
    """Create one Windows task per enabled row (each row's own time/frequency)."""
    if sys.platform != "win32":
        return False, "Windows Task Scheduler is only supported on Windows."
    cfg = load_config()
    apply_panel_defaults_to_rows(cfg)
    save_config(cfg)
    cfg = load_config()
    rows = [r for r in (cfg.get("rows") or []) if r.get("schedule_enabled", True)]
    if not rows:
        return False, "No schedule-enabled database rows. Enable at least one row."

    _delete_legacy_tasks()
    for row in cfg.get("rows") or []:
        sid = (row.get("schedule_id") or "").strip()
        if sid:
            _schtasks_run(["/Delete", "/TN", row_task_name(sid), "/F"])

    msgs: List[str] = []
    failures: List[str] = []
    registered_sids: List[str] = []
    for idx, row in enumerate(rows):
        sid = (row.get("schedule_id") or "").strip()
        name = row_log_name(row)
        freq = _normalize_frequency(str(row.get("schedule_frequency") or "daily"))
        base_t = _normalize_time(str(row.get("schedule_time") or _DEFAULT_TIME))
        t = _stagger_time(base_t, idx)
        day = _normalize_weekly_day(str(row.get("schedule_weekly_day") or "MON"))
        tn = row_task_name(sid)
        tr = task_scheduler_tr(freq, sid)
        sch_args = _recurring_schtasks_args(freq, t, day)
        ok, msg = _schtasks_run(["/Create", "/F", "/TN", tn, "/TR", tr, *sch_args])
        if ok:
            registered_sids.append(sid)
            row["schedule_registered_time"] = t
            row["schedule_registered_frequency"] = freq
            when = schedule_summary(row)
            msgs.append(f"{name}: {when}")
        else:
            failures.append(f"{name}: {msg}")

    def _rollback_registered() -> None:
        for rsid in registered_sids:
            _schtasks_run(["/Delete", "/TN", row_task_name(rsid), "/F"])
        disable_logon_startup()

    if failures:
        _rollback_registered()
        return False, "Registration failed — no tasks left active. " + "; ".join(failures[:5])

    run_at_logon = bool(cfg.get("run_at_logon"))
    if run_at_logon:
        ok2, msg2 = enable_logon_startup()
        if not ok2:
            _rollback_registered()
            return False, msg2
        msgs.append(msg2)
    else:
        disable_logon_startup()
        msgs.append("Sign-in startup omitted.")

    detail = f"Registered {len(registered_sids)} per-row task(s). " + "; ".join(msgs[:10])
    cfg = load_config()
    by_sid = {(r.get("schedule_id") or "").strip(): r for r in (cfg.get("rows") or [])}
    for row in rows:
        sid = (row.get("schedule_id") or "").strip()
        if sid in by_sid:
            for key in (
                "schedule_frequency",
                "schedule_time",
                "schedule_weekly_day",
                "schedule_registered_time",
                "schedule_registered_frequency",
                "schedule_customized",
            ):
                if key in row:
                    by_sid[sid][key] = row[key]
    cfg["tasks_registered"] = True
    cfg["tasks_registered_utc"] = datetime.now(timezone.utc).isoformat()
    cfg["tasks_registered_detail"] = detail
    save_config(cfg)
    return True, detail


def unregister_windows_tasks() -> Tuple[bool, str]:
    if sys.platform != "win32":
        return False, "Windows Task Scheduler is only supported on Windows."
    errs: List[str] = []
    cfg = load_config()
    for row in cfg.get("rows") or []:
        sid = (row.get("schedule_id") or "").strip()
        if sid:
            ok, msg = _schtasks_run(["/Delete", "/TN", row_task_name(sid), "/F"])
            if not ok and "cannot find" not in msg.lower():
                errs.append(msg)
    for tn in (TASK_RECURRING, TASK_DAILY_LEGACY, TASK_LOGON):
        ok, msg = _schtasks_run(["/Delete", "/TN", tn, "/F"])
        if not ok and "cannot find" not in msg.lower():
            errs.append(msg)
    disable_logon_startup()
    cfg = load_config()
    cfg["tasks_registered"] = False
    cfg["tasks_registered_utc"] = ""
    cfg["tasks_registered_detail"] = ""
    save_config(cfg)
    if errs:
        return False, "; ".join(errs)
    return True, "Windows scheduled tasks removed."


def windows_tasks_status() -> Dict[str, Any]:
    cfg = load_config()
    enabled = [r for r in (cfg.get("rows") or []) if r.get("schedule_enabled", True)]
    row_ok = 0
    for row in enabled:
        sid = (row.get("schedule_id") or "").strip()
        if sid and task_exists(row_task_name(sid)):
            row_ok += 1
    legacy = task_exists(TASK_RECURRING) or task_exists(TASK_DAILY_LEGACY)
    logon = logon_startup_enabled() or task_exists(TASK_LOGON)
    return {
        "row_tasks_ok": row_ok,
        "row_tasks_expected": len(enabled),
        "recurring": row_ok > 0 or legacy,
        "daily": row_ok > 0 or legacy,
        "logon": logon,
    }


def schedule_is_registered() -> bool:
    st = windows_tasks_status()
    if st.get("row_tasks_expected"):
        return int(st.get("row_tasks_ok") or 0) > 0
    return bool(st.get("recurring"))


def _backup_unc_from_row(row: Dict[str, Any]) -> str:
    try:
        from azure_migration_tool.src.orchestration.job_spreadsheet import (
            backup_unc_from_prerequisite_row,
        )
    except ImportError:
        from src.orchestration.job_spreadsheet import backup_unc_from_prerequisite_row
    return backup_unc_from_prerequisite_row(row)


def _migration_backup_unc(row: Dict[str, Any]) -> str:
    stored = _backup_unc_from_row(row)
    if stored:
        return stored
    try:
        from gui.utils.org_settings import effective_default_backup_unc_path
    except ImportError:
        from azure_migration_tool.gui.utils.org_settings import effective_default_backup_unc_path
    return effective_default_backup_unc_path()


def build_job_from_row(row: Dict[str, Any], project_path: str, blob_defaults: Dict[str, str]) -> Dict[str, Any]:
    try:
        from src.migration.prerequisites_check import merge_row_with_defaults
    except ImportError:
        from azure_migration_tool.src.migration.prerequisites_check import merge_row_with_defaults
    try:
        from azure_migration_tool.src.orchestration.job_spreadsheet import prerequisite_row_to_job
    except ImportError:
        from src.orchestration.job_spreadsheet import prerequisite_row_to_job

    merged = merge_row_with_defaults(dict(row), blob_defaults)
    backup_unc = _migration_backup_unc(merged)
    if backup_unc:
        merged["backup_unc_path"] = backup_unc
        merged["local_backup_path"] = backup_unc
    label = str(merged.get("row_label") or merged.get("src_db") or "db").strip()
    safe = re.sub(r"[^\w\-]+", "-", label).strip("-")[:32] or "db"
    jid = f"sched-{uuid4().hex[:8]}-{safe}"
    job = prerequisite_row_to_job(merged, job_id=jid)
    if backup_unc:
        job.setdefault("local_backup", {})["path"] = backup_unc
    if project_path:
        job["project_path"] = project_path
    job["_run_origin"] = "scheduled"
    job["_headless_scheduled"] = True
    return job


def _apply_drop_existing(job: Dict[str, Any]) -> None:
    try:
        from src.orchestration.bulk_local_blob_pipeline import resolve_restore_database_name
    except ImportError:
        from azure_migration_tool.src.orchestration.bulk_local_blob_pipeline import (
            resolve_restore_database_name,
        )
    tgt = job.get("restore_target") or {}
    src = job.get("source") or {}
    dbs = list(src.get("databases") or [])
    dest = (job.get("dest_db") or tgt.get("database") or "").strip()
    if not dest and dbs:
        dest = (dbs[0] or "").strip()
    src_db = (dbs[0] if dbs else dest) or dest
    if not src_db:
        return
    name = resolve_restore_database_name(src_db, job=job, target=tgt)
    job.setdefault("restore_options", {})
    job["restore_options"]["drop_existing_confirmed_databases"] = [name]


def _row_last_run_dt(row: Dict[str, Any]) -> Optional[datetime]:
    last = (row.get("last_run_utc") or "").strip()
    status = (row.get("last_run_status") or "").strip().lower()
    if not last or status not in ("success", "completed", "completed_with_errors"):
        return None
    try:
        return datetime.fromisoformat(last.replace("Z", "+00:00"))
    except ValueError:
        return None


def _should_skip_logon_for_row(row: Dict[str, Any]) -> bool:
    sid = (row.get("schedule_id") or "").strip()
    if sid and task_exists(row_task_name(sid)):
        dt = _row_last_run_dt(row)
        if dt is not None:
            now = datetime.now(timezone.utc)
            if now - dt < _LOGON_SKIP_IF_TASK_WITHIN:
                return True
    dt = _row_last_run_dt(row)
    if dt is None:
        return False
    now = datetime.now(timezone.utc)
    freq = _normalize_frequency(str(row.get("schedule_frequency") or "daily"))
    if freq == "hourly":
        return (now - dt).total_seconds() < 3600
    return dt.date() == now.date()


def _find_row(cfg: Dict[str, Any], schedule_id: str) -> Optional[Dict[str, Any]]:
    sid = (schedule_id or "").strip()
    if not sid:
        return None
    for row in cfg.get("rows") or []:
        if (row.get("schedule_id") or "").strip() == sid:
            return row
    return None


def _run_rows(
    rows: List[Dict[str, Any]],
    *,
    trigger: str,
    cfg: Dict[str, Any],
) -> int:
    blob_defaults = dict(cfg.get("blob_defaults") or {})
    project_path = (cfg.get("project_path") or "").strip()
    allow_drop = bool(cfg.get("allow_drop_existing"))

    try:
        from azure_migration_tool.src.orchestration.job_defaults import prepare_job_with_defaults
    except ImportError:
        from src.orchestration.job_defaults import prepare_job_with_defaults
    try:
        from azure_migration_tool.src.orchestration.mcp_agent import validate_prepared_job
    except ImportError:
        from src.orchestration.mcp_agent import validate_prepared_job
    try:
        from azure_migration_tool.mcp_server import _run_job_dict
    except ImportError:
        from mcp_server import _run_job_dict  # type: ignore[no-redef]
    try:
        try:
            from gui.utils.run_history import record_pipeline_run_failed, record_pipeline_run_started
        except ImportError:
            from azure_migration_tool.gui.utils.run_history import (
                record_pipeline_run_failed,
                record_pipeline_run_started,
            )
    except ImportError:
        record_pipeline_run_started = None  # type: ignore[misc, assignment]
        record_pipeline_run_failed = None  # type: ignore[misc, assignment]

    trig = (trigger or "manual").strip().lower()
    append_log(f"Start ({trig}): {len(rows)} row(s).")
    failures = 0
    now_iso = datetime.now(timezone.utc).isoformat()
    for row in rows:
        label = row_log_name(row)
        if trig == "logon" and _should_skip_logon_for_row(row):
            append_log(f"Skip ({trig}) {label}: recent successful run.")
            continue
        row_ok = False
        try:
            job = build_job_from_row(dict(row), project_path, blob_defaults)
            prepared = prepare_job_with_defaults(dict(job))
            report = validate_prepared_job(prepared)
            issues = report.get("issues") or []
            if issues:
                msg = "; ".join(str(i) for i in issues[:5])
                append_log(f"FAIL {label}: {msg}")
                failures += 1
                row["last_run_utc"] = now_iso
                row["last_run_status"] = "failed"
                continue
            if allow_drop:
                _apply_drop_existing(prepared)
            if record_pipeline_run_started:
                record_pipeline_run_started(prepared, origin="scheduled")
            _run_job_dict(prepared)
            append_log(f"OK {label}")
            row_ok = True
        except Exception as exc:
            append_log(f"FAIL {label}: {exc}")
            if record_pipeline_run_failed:
                try:
                    record_pipeline_run_failed(
                        build_job_from_row(dict(row), project_path, blob_defaults),
                        str(exc),
                        origin="scheduled",
                    )
                except Exception:
                    pass
            failures += 1
        row["last_run_utc"] = now_iso
        row["last_run_status"] = "success" if row_ok else "failed"

    status = "success" if failures == 0 else "failed"
    cfg = load_config()
    sid_to_row = {(r.get("schedule_id") or "").strip(): r for r in (cfg.get("rows") or [])}
    for row in rows:
        sid = (row.get("schedule_id") or "").strip()
        if sid in sid_to_row:
            sid_to_row[sid]["last_run_utc"] = row.get("last_run_utc", "")
            sid_to_row[sid]["last_run_status"] = row.get("last_run_status", "")
    cfg["last_run_utc"] = now_iso
    cfg["last_run_status"] = status
    cfg["last_run_trigger"] = trig
    save_config(cfg)
    append_log(f"Finished ({trig}): {status}, {failures} failure(s).")
    return 0 if failures == 0 else 1


def run_scheduled_migration(
    *,
    trigger: str = "manual",
    schedule_id: str = "",
    schedule_ids: Optional[List[str]] = None,
) -> int:
    append_log(
        f"Worker invoked trigger={(trigger or 'manual')} "
        f"schedule_id={(schedule_id or '').strip() or '-'}"
    )
    cfg = load_config()
    if not cfg.get("master_enabled"):
        append_log(f"Skip ({trigger}): master switch is off.")
        return 0
    trig = (trigger or "manual").strip().lower()

    with scheduled_run_lock() as locked:
        if not locked:
            append_log(f"Skip ({trig}): another scheduled migration is already running.")
            return 0

        ids = [s.strip() for s in (schedule_ids or []) if (s or "").strip()]
        sid = (schedule_id or "").strip()
        if sid:
            ids = [sid]
        if ids:
            picked: List[Dict[str, Any]] = []
            for i in ids:
                row = _find_row(cfg, i)
                if not row:
                    append_log(f"Skip ({trig}): unknown schedule id {i}.")
                    return 1
                if not row.get("schedule_enabled", True):
                    append_log(f"Skip ({trig}): row {row_log_name(row)} schedule disabled.")
                    continue
                picked.append(row)
            if not picked:
                return 0
            return _run_rows(picked, trigger=trig, cfg=cfg)

        rows = [r for r in (cfg.get("rows") or []) if r.get("schedule_enabled", True)]
        if not rows:
            append_log(f"Skip ({trig}): no schedule-enabled rows.")
            return 0
        return _run_rows(rows, trigger=trig, cfg=cfg)