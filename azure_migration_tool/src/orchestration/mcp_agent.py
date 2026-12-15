# Author: Satish Chauhan

"""Agent-oriented MCP helpers: validation gates, discovery, async runs, resume."""

from __future__ import annotations

import json
import os
import re
import threading
import uuid
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

_DEMO_DB_PATTERN = re.compile(
    r"(demo|test|preprod|pytest|smoke|sample|uat|qa|dev)",
    re.IGNORECASE,
)
_RUN_FILENAME = "mcp_agent_runs.json"
_EVENTS_FILENAME = "mcp_agent_events.jsonl"
_MAX_RUNS = 80
_MAX_LOG_TAIL = 120
_registry_lock = threading.Lock()

EntraAuthModes = frozenset({"entra_mfa", "entra_password", "azure_ad", "active_directory_interactive"})


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _settings_dir() -> Path:
    if os.name == "nt":
        base = Path(os.environ.get("APPDATA", os.path.expanduser("~"))) / "AzureMigrationTool"
    else:
        base = Path(os.path.expanduser("~")) / ".azure_migration_tool"
    base.mkdir(parents=True, exist_ok=True)
    return base


def _runs_path() -> Path:
    return _settings_dir() / _RUN_FILENAME


def _events_path() -> Path:
    return _settings_dir() / _EVENTS_FILENAME


def append_local_event(
    run_handle: str,
    event_type: str,
    payload: Optional[Dict[str, Any]] = None,
) -> None:
    """Append-only local event stream (no Azure messaging)."""
    line = {
        "ts_utc": _now_iso(),
        "run_handle": (run_handle or "").strip(),
        "type": (event_type or "").strip(),
        "payload": payload or {},
    }
    try:
        with _events_path().open("a", encoding="utf-8") as f:
            f.write(json.dumps(line, ensure_ascii=False) + "\n")
    except OSError:
        pass


def tail_local_events(
    run_handle: str = "",
    limit: int = 50,
) -> Dict[str, Any]:
    path = _events_path()
    if not path.is_file():
        return {"count": 0, "events": [], "path": str(path)}
    needle = (run_handle or "").strip()
    lines = path.read_text(encoding="utf-8").splitlines()
    events: List[Dict[str, Any]] = []
    for raw in reversed(lines):
        if len(events) >= max(1, limit):
            break
        try:
            row = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        if needle and row.get("run_handle") != needle:
            continue
        events.append(row)
    events.reverse()
    return {"count": len(events), "events": events, "path": str(path)}


def _read_runs_file() -> Dict[str, Any]:
    path = _runs_path()
    if not path.is_file():
        return {"runs": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("runs"), dict):
            return data
    except (OSError, json.JSONDecodeError):
        pass
    return {"runs": {}}


def _write_runs_file(data: Dict[str, Any]) -> None:
    runs = data.get("runs") if isinstance(data.get("runs"), dict) else {}
    if len(runs) > _MAX_RUNS:
        ordered = sorted(
            runs.items(),
            key=lambda kv: (kv[1].get("started_utc") or ""),
        )
        for key, _ in ordered[: len(runs) - _MAX_RUNS]:
            runs.pop(key, None)
    _runs_path().write_text(json.dumps({"runs": runs}, indent=2), encoding="utf-8")


def infer_entra_user_from_environment() -> str:
    """Best-effort UPN for restore_target when profile.restore_user is empty."""
    try:
        from azure_migration_tool.src.utils.azcopy_utils import get_azure_cli_account
    except ImportError:
        try:
            from src.utils.azcopy_utils import get_azure_cli_account
        except ImportError:
            return ""
    try:
        return (get_azure_cli_account().get("user") or "").strip()
    except Exception:
        return ""


def validate_prepared_job(job: Dict[str, Any]) -> Dict[str, Any]:
    """
    Strict validation before any expensive step runs.
    Combines worker structural checks with agent gates (Entra user, blob, steps).
    """
    try:
        from azure_migration_tool.worker.__main__ import _validate_job
    except ImportError:
        from worker.__main__ import _validate_job  # type: ignore[no-redef]

    issues = list(_validate_job(job))
    warnings: List[str] = []

    steps = job.get("steps") or {}
    do_upload = bool(steps.get("upload", not job.get("skip_upload", False)))
    do_restore = bool(steps.get("restore", not job.get("skip_restore", False)))
    tgt = job.get("restore_target") or {}
    auth = (tgt.get("auth") or "entra_mfa").strip().lower()

    if do_restore:
        if auth in EntraAuthModes and not (tgt.get("user") or "").strip():
            issues.append(
                "restore_target.user (UPN/email) is required when restore uses Entra auth "
                "(entra_mfa). Set it in the job, environment profile restore_user, or run az login."
            )
        if auth == "sql" and not (tgt.get("user") or "").strip():
            issues.append("restore_target.user is required for SQL auth restore.")

    if do_upload or do_restore:
        blob = job.get("blob") or {}
        mode = (blob.get("auth_mode") or "").strip().lower()
        has_url = bool((blob.get("storage_account_url") or "").strip())
        has_cs = bool((blob.get("connection_string") or "").strip())
        use_saved = bool(blob.get("use_saved_settings"))
        if not has_url and not has_cs and not use_saved:
            issues.append(
                "blob storage is not configured (storage_account_url, connection_string, "
                "or use_saved_settings)."
            )
        if mode == "managed_identity" and not has_url and not use_saved:
            issues.append("blob.auth_mode managed_identity requires storage_account_url or saved settings.")

    eff = job.get("_effective") or {}
    if eff.get("defaults_applied", {}).get("restore_target", {}).get("user"):
        warnings.append("restore_target.user was filled from defaults (profile or az login).")

    if job.get("_environment_resolution", {}).get("ambiguous"):
        warnings.append(str(job["_environment_resolution"].get("warning") or "Ambiguous environment."))

    steps = job.get("steps") or {}
    do_backup = bool(steps.get("backup", not job.get("skip_backup", False)))
    if do_backup:
        src = job.get("source") or {}
        server = (src.get("server") or "").strip()
        auth = (src.get("auth") or "windows").strip()
        user = (src.get("user") or "").strip()
        password = src.get("password")
        databases = [str(d).strip() for d in (src.get("databases") or []) if str(d).strip()]
        if server and databases:
            try:
                from azure_migration_tool.src.migration.prerequisites_check import (
                    test_src_backup_database_permission,
                )
            except ImportError:
                from src.migration.prerequisites_check import test_src_backup_database_permission

            def _noop(_m: str) -> None:
                pass

            for db in databases:
                ok, msg = test_src_backup_database_permission(
                    "Source", server, db, auth, user, password, _noop
                )
                if not ok:
                    issues.append(f"Source backup permission on [{db}]: {msg}")

    return {
        "valid": not issues,
        "issues": issues,
        "warnings": warnings,
        "job_id": (job.get("job_id") or "").strip(),
        "environment": (job.get("environment") or "").strip(),
    }


def prepare_and_validate_job(raw: Dict[str, Any]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    try:
        from azure_migration_tool.worker.__main__ import _prepare_job
    except ImportError:
        from worker.__main__ import _prepare_job  # type: ignore[no-redef]
    job = _prepare_job(deepcopy(raw))
    try:
        from azure_migration_tool.src.orchestration.profile_pairing import apply_blob_mi_pairing
    except ImportError:
        from src.orchestration.profile_pairing import apply_blob_mi_pairing
    job, pairing_notes = apply_blob_mi_pairing(job)
    report = validate_prepared_job(job)
    if pairing_notes:
        report.setdefault("warnings", []).extend(pairing_notes)
    return job, report


def get_org_context() -> Dict[str, Any]:
    try:
        from gui.utils.org_settings import load_org_settings
    except ImportError:
        from azure_migration_tool.gui.utils.org_settings import load_org_settings
    try:
        from gui.utils.environment_profiles import load_environment_profiles
    except ImportError:
        from azure_migration_tool.gui.utils.environment_profiles import load_environment_profiles

    org = load_org_settings()
    profiles = load_environment_profiles()
    env_profiles = profiles.get("profiles") or {}
    summary = {}
    for env, prof in env_profiles.items():
        if not isinstance(prof, dict):
            continue
        summary[env] = {
            "mi_server": (prof.get("mi_server") or "").strip(),
            "storage_account_url": (prof.get("storage_account_url") or "").strip(),
            "container": (prof.get("container") or "sqlbackups").strip(),
            "restore_user_set": bool((prof.get("restore_user") or "").strip()),
            "blob_folder_prefix": (prof.get("blob_folder_prefix") or "").strip(),
        }
    cli_user = infer_entra_user_from_environment()
    return {
        "organization": {
            "default_backup_unc_path": (org.get("default_backup_unc_path") or "").strip(),
            "default_blob_folder_prefix": (org.get("default_blob_folder_prefix") or "").strip(),
            "default_project_path": (org.get("default_project_path") or "").strip(),
        },
        "default_environment": profiles.get("default_environment") or "uat",
        "environment_profiles": summary,
        "entra_user_hint": cli_user,
        "mcp_endpoint_file": str(_settings_dir() / "mcp_endpoint.json"),
    }


def _parse_server_db_keys() -> List[Tuple[str, str]]:
    path = _settings_dir() / "local_backup_settings.json"
    if not path.is_file():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    stripes = data.get("stripes_by_database") or {}
    out: List[Tuple[str, str]] = []
    for key in stripes:
        if "|" not in key:
            continue
        server, db = key.split("|", 1)
        server = server.strip()
        db = db.strip()
        if server and db and "loading databases" not in db.lower():
            out.append((server, db))
    return out


def discover_sql_sources(
    server_filter: str = "",
    include_history: bool = True,
    limit: int = 100,
) -> Dict[str, Any]:
    """Servers seen in tool history (backup stripes + recent runs); no network probe."""
    needle = (server_filter or "").strip().lower()
    servers: Dict[str, Dict[str, Any]] = {}

    for server, db in _parse_server_db_keys():
        if needle and needle not in server.lower():
            continue
        slot = servers.setdefault(
            server,
            {"server": server, "databases_seen": [], "sources": set()},
        )
        slot["sources"].add("local_backup_settings")
        if db not in slot["databases_seen"]:
            slot["databases_seen"].append(db)

    if include_history:
        try:
            from gui.utils.run_history import load_run_history
        except ImportError:
            from azure_migration_tool.gui.utils.run_history import load_run_history
        for row in load_run_history(min(200, max(limit, 20))):
            srv = (row.get("source_server") or "").strip()
            if not srv or (needle and needle not in srv.lower()):
                continue
            slot = servers.setdefault(srv, {"server": srv, "databases_seen": [], "sources": set()})
            slot["sources"].add("run_history")
            db = (row.get("source_database") or "").strip()
            if db and db not in slot["databases_seen"]:
                slot["databases_seen"].append(db)

    items = []
    for srv, meta in sorted(servers.items(), key=lambda x: x[0].lower())[: max(1, limit)]:
        dbs = meta["databases_seen"]
        demo = [d for d in dbs if _DEMO_DB_PATTERN.search(d)]
        items.append(
            {
                "server": srv,
                "database_count": len(dbs),
                "demo_candidates": demo[:20],
                "databases_preview": dbs[:15],
                "sources": sorted(meta["sources"]),
            }
        )
    return {
        "count": len(items),
        "servers": items,
        "hint": "Use amt_list_sql_databases(server) to refresh live inventory.",
    }


def list_sql_databases(
    server: str,
    auth: str = "windows",
    user: str = "",
    password: str = "",
    demo_only: bool = False,
    limit: int = 200,
) -> Dict[str, Any]:
    try:
        from gui.utils.database_utils import list_databases
    except ImportError:
        from azure_migration_tool.gui.utils.database_utils import list_databases

    names = list_databases(
        server,
        auth,
        user,
        password or None,
        timeout=15,
    )
    if demo_only:
        names = [n for n in names if _DEMO_DB_PATTERN.search(n)]
    names = sorted(names, key=str.lower)[: max(1, limit)]
    return {
        "server": server,
        "auth": auth,
        "count": len(names),
        "databases": names,
        "demo_suggestions": [n for n in names if _DEMO_DB_PATTERN.search(n)][:25],
    }


def build_resume_job(
    result_path: str,
    steps: Optional[List[str]] = None,
    restore_user: str = "",
) -> Dict[str, Any]:
    path = Path(result_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(str(path))
    result = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(result, dict):
        raise ValueError("result file must be a JSON object.")

    try:
        from gui.utils.agent_ops_retry import build_retry_job, failed_steps_from_run, load_run_artifacts
    except ImportError:
        from azure_migration_tool.gui.utils.agent_ops_retry import (
            build_retry_job,
            failed_steps_from_run,
            load_run_artifacts,
        )

    retry_steps = steps or failed_steps_from_run(result)
    if not retry_steps:
        retry_steps = ["restore"]
    hist_row = {
        "result_path": str(path),
        "effective_job_path": result.get("effective_job_path") or "",
        "job_id": result.get("job_id") or "",
    }
    base_job, _, err = load_run_artifacts(hist_row)
    if err and not base_job:
        ep = result.get("effective_job_path") or ""
        if ep and Path(ep).is_file():
            base_job = json.loads(Path(ep).read_text(encoding="utf-8"))
        else:
            raise ValueError(err or "Could not load effective job for resume.")

    job, build_err = build_retry_job(base_job, result, retry_steps)
    if build_err or not job:
        raise ValueError(build_err or "Could not build resume job.")

    if restore_user.strip():
        tgt = job.setdefault("restore_target", {})
        if isinstance(tgt, dict):
            tgt["user"] = restore_user.strip()
    elif not ((job.get("restore_target") or {}).get("user") or "").strip():
        cli = infer_entra_user_from_environment()
        if cli:
            job.setdefault("restore_target", {})["user"] = cli

    _, validation = prepare_and_validate_job(job)
    return {
        "resume_job": job,
        "retry_steps": retry_steps,
        "validation": validation,
        "source_result_path": str(path),
    }


class McpRunRegistry:
    """In-process + on-disk run handles for long MCP migrations."""

    @staticmethod
    def create_handle() -> str:
        return uuid.uuid4().hex

    @staticmethod
    def start_async(
        job: Dict[str, Any],
        *,
        run_job: Callable[[Dict[str, Any]], Dict[str, Any]],
        origin: str = "mcp",
    ) -> Dict[str, Any]:
        handle = McpRunRegistry.create_handle()
        snapshot = {
            "run_handle": handle,
            "status": "queued",
            "started_utc": _now_iso(),
            "ended_utc": "",
            "job_id": (job.get("job_id") or "").strip(),
            "origin": origin,
            "cancel_requested": False,
            "progress": "",
            "current_step": "",
            "log_tail": [],
            "result_path": "",
            "summary_status": "",
            "errors": [],
        }
        with _registry_lock:
            data = _read_runs_file()
            data["runs"][handle] = snapshot
            _write_runs_file(data)

        def work() -> None:
            McpRunRegistry._update(handle, status="running")
            append_local_event(handle, "run_started", {"job_id": snapshot["job_id"]})
            try:
                job_run = deepcopy(job)
                job_run["_run_origin"] = origin
                job_run["_mcp_run_handle"] = handle
                summary = run_job(job_run)
                rp = (summary.get("result_path") or "").strip()
                status = (summary.get("status") or "failed").lower()
                McpRunRegistry._update(
                    handle,
                    status="completed",
                    ended_utc=_now_iso(),
                    summary_status=status,
                    result_path=rp,
                    errors=list(summary.get("errors") or [])[:20],
                    log_tail=list(summary.get("_log_tail") or [])[-80:],
                )
                append_local_event(
                    handle,
                    "run_completed",
                    {"summary_status": status, "result_path": rp},
                )
            except Exception as exc:
                McpRunRegistry._update(
                    handle,
                    status="failed",
                    ended_utc=_now_iso(),
                    errors=[str(exc)],
                )
                append_local_event(handle, "run_failed", {"error": str(exc)})

        append_local_event(handle, "run_queued", {"job_id": snapshot["job_id"]})
        threading.Thread(target=work, name=f"mcp-run-{handle[:8]}", daemon=True).start()
        return {"run_handle": handle, "status": "queued", "job_id": snapshot["job_id"]}

    @staticmethod
    def append_log(handle: str, message: str) -> None:
        text = str(message)
        with _registry_lock:
            data = _read_runs_file()
            run = data["runs"].get(handle)
            if not isinstance(run, dict):
                return
            tail = list(run.get("log_tail") or [])
            tail.append(text)
            run["log_tail"] = tail[-_MAX_LOG_TAIL:]
            data["runs"][handle] = run
            _write_runs_file(data)

    @staticmethod
    def update_step(
        handle: str,
        *,
        database: str,
        step: str,
        status: str,
        detail: str = "",
        percent: Optional[float] = None,
    ) -> None:
        try:
            from gui.utils.agent_ops_progress import format_step_chips
        except ImportError:
            from azure_migration_tool.gui.utils.agent_ops_progress import format_step_chips
        chip_source = {}
        with _registry_lock:
            data = _read_runs_file()
            run = data["runs"].get(handle)
            if not isinstance(run, dict):
                return
            steps = run.setdefault("step_state", {})
            if not isinstance(steps, dict):
                steps = {}
                run["step_state"] = steps
            slot = steps.setdefault(step, {})
            if not isinstance(slot, dict):
                slot = {}
            slot["status"] = status
            if percent is not None:
                slot["percent"] = percent
            if detail:
                slot["detail"] = detail
            steps[step] = slot
            run["current_step"] = step
            run["current_database"] = database
            chip_source = dict(steps)
            data["runs"][handle] = run
            _write_runs_file(data)
        append_local_event(
            handle,
            "step",
            {
                "database": database,
                "step": step,
                "status": status,
                "detail": detail,
                "percent": percent,
            },
        )
        try:
            progress = format_step_chips(chip_source)
            McpRunRegistry._update(handle, progress=progress)
        except Exception:
            pass

    @staticmethod
    def _update(handle: str, **fields: Any) -> None:
        with _registry_lock:
            data = _read_runs_file()
            run = data["runs"].get(handle)
            if not isinstance(run, dict):
                return
            if run.get("cancel_requested") and fields.get("status") == "running":
                fields["status"] = "cancelling"
            run.update(fields)
            data["runs"][handle] = run
            _write_runs_file(data)

    @staticmethod
    def get(handle: str) -> Optional[Dict[str, Any]]:
        data = _read_runs_file()
        run = data.get("runs", {}).get(handle)
        return dict(run) if isinstance(run, dict) else None

    @staticmethod
    def cancel(handle: str) -> Dict[str, Any]:
        with _registry_lock:
            data = _read_runs_file()
            run = data["runs"].get(handle)
            if not isinstance(run, dict):
                return {"run_handle": handle, "ok": False, "error": "unknown handle"}
            st = (run.get("status") or "").lower()
            if st in ("completed", "failed", "cancelled"):
                return {"run_handle": handle, "ok": False, "error": f"run already {st}"}
            run["cancel_requested"] = True
            if st == "queued":
                run["status"] = "cancelled"
                run["ended_utc"] = _now_iso()
            data["runs"][handle] = run
            _write_runs_file(data)
        return {
            "run_handle": handle,
            "ok": True,
            "note": "Cancel flag set; in-flight SQL/AzCopy steps may still finish current operation.",
        }

    @staticmethod
    def list_runs(limit: int = 30) -> Dict[str, Any]:
        data = _read_runs_file()
        runs = data.get("runs") or {}
        ordered = sorted(
            runs.values(),
            key=lambda r: (r.get("started_utc") or ""),
            reverse=True,
        )[: max(1, limit)]
        return {"count": len(ordered), "runs": ordered}


def wait_migration_run(
    run_handle: str,
    *,
    timeout_sec: int = 60,
    poll_interval_sec: float = 2.0,
) -> Dict[str, Any]:
    """Local poll loop for agents (no Azure queue). Returns when done or timeout."""
    import time

    handle = (run_handle or "").strip()
    deadline = time.monotonic() + max(1, int(timeout_sec))
    last: Optional[Dict[str, Any]] = None
    while time.monotonic() < deadline:
        last = McpRunRegistry.get(handle)
        if not last:
            return {"ok": False, "error": "unknown run_handle", "completed": True}
        st = (last.get("status") or "").lower()
        if st in ("completed", "failed", "cancelled"):
            return {
                "ok": True,
                "completed": True,
                "run": last,
                "result_path": last.get("result_path") or "",
            }
        time.sleep(max(0.5, float(poll_interval_sec)))
    return {
        "ok": True,
        "completed": False,
        "run": last or {},
        "hint": "Poll again with amt_wait_migration_run or amt_get_migration_run.",
    }


def run_local_agent_workflow(
    *,
    source_server: str,
    database: str,
    environment: str = "",
    restore_user: str = "",
    async_run: bool = True,
    export_brief: bool = False,
    resume_from_result_path: str = "",
    allow_drop_existing: bool = False,
    schema_validation: bool = True,
    data_validation: bool = True,
    run_job: Callable[[Dict[str, Any]], Dict[str, Any]],
) -> Dict[str, Any]:
    """
    Local-first agent path: context → job → validate → run (no Azure Service Bus / Cosmos).
    """
    append_local_event("", "workflow_start", {"server": source_server, "database": database})

    if resume_from_result_path.strip():
        built = build_resume_job(resume_from_result_path, restore_user=restore_user)
        if not built["validation"]["valid"]:
            return {"status": "rejected", "phase": "resume_validate", **built}
        raw = built["resume_job"]
    else:
        ctx = get_org_context()
        org = ctx.get("organization") or {}
        env = (environment or "").strip()
        if not env:
            try:
                from azure_migration_tool.src.orchestration.environment_resolver import (
                    resolve_environment_for_job,
                )
            except ImportError:
                from src.orchestration.environment_resolver import resolve_environment_for_job
            resolved = resolve_environment_for_job(
                {"source": {"databases": [database.strip()]}, "environment": ""}
            )
            env = (resolved.get("environment") or ctx.get("default_environment") or "uat").strip()
        try:
            from gui.utils.environment_profiles import get_profile
        except ImportError:
            from azure_migration_tool.gui.utils.environment_profiles import get_profile
        prof = get_profile(env) or {}
        user = (restore_user or ctx.get("entra_user_hint") or (prof.get("restore_user") or "")).strip()
        mi_server = (prof.get("mi_server") or "").strip()
        try:
            from azure_migration_tool.src.orchestration.profile_pairing import (
                apply_blob_mi_pairing,
                _storage_host_from_job,
                load_blob_mi_pairings,
            )
        except ImportError:
            from src.orchestration.profile_pairing import (  # type: ignore[no-redef]
                apply_blob_mi_pairing,
                _storage_host_from_job,
                load_blob_mi_pairings,
            )
        storage_url = (prof.get("storage_account_url") or "").strip()
        host = _storage_host_from_job({"blob": {"storage_account_url": storage_url}})
        paired = (load_blob_mi_pairings().get(host) or "").strip()
        if paired:
            mi_server = paired
        raw = {
            "job_id": f"local-agent-{database[:24]}-{uuid.uuid4().hex[:8]}",
            "environment": env,
            "steps": {
                "backup": True,
                "upload": True,
                "restore": True,
                "schema_validation": bool(schema_validation),
                "data_validation": bool(data_validation),
            },
            "source": {
                "server": source_server.strip(),
                "auth": "windows",
                "databases": [database.strip()],
            },
            "local_backup": {"path": org.get("default_backup_unc_path") or ""},
            "blob": {
                "use_profile": True,
                "profile": env,
                "folder": org.get("default_blob_folder_prefix") or "",
            },
            "restore_target": {
                "server": mi_server,
                "auth": "entra_mfa",
                "user": user,
                "target_managed_instance": bool(prof.get("target_managed_instance", True)),
            },
            "output": {"project_path": org.get("default_project_path") or ""},
        }
        if allow_drop_existing:
            raw["restore_options"] = {
                "drop_existing_confirmed_databases": [database.strip()],
            }

    return start_agent_migration(
        raw,
        async_mode=async_run,
        run_job=run_job,
        export_brief=export_brief,
        origin="local_agent",
    )


def start_agent_migration(
    raw_job: Dict[str, Any],
    *,
    async_mode: bool = True,
    run_job: Callable[[Dict[str, Any]], Dict[str, Any]],
    export_brief: bool = False,
    origin: str = "mcp_agent",
) -> Dict[str, Any]:
    """
    Agent workflow entry: prepare → validate gate → run (sync or async).
  """
    job, validation = prepare_and_validate_job(raw_job)
    if not validation["valid"]:
        return {
            "status": "rejected",
            "phase": "validate",
            "validation": validation,
        }

    payload = {
        "status": "accepted",
        "phase": "run",
        "validation": validation,
        "effective_job": job,
    }
    if async_mode:
        started = McpRunRegistry.start_async(job, run_job=run_job, origin=origin)
        payload["async"] = started
        payload["status"] = "running"
        payload["poll_tool"] = "amt_get_migration_run"
        return payload

    summary = run_job(job)
    payload["run"] = summary
    payload["status"] = (summary.get("status") or "failed").lower()
    if export_brief and summary.get("result_path"):
        try:
            from azure_migration_tool.src.orchestration.migration_brief import export_migration_brief
        except ImportError:
            from src.orchestration.migration_brief import export_migration_brief
        rp = Path(str(summary["result_path"]))
        brief = rp.parent / f"{summary.get('job_id') or rp.stem}_migration_brief.md"
        export_migration_brief(str(brief), result_path=str(rp), format="markdown")
        payload["brief_path"] = str(brief)
    return payload