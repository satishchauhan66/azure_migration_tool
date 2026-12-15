# Author: Satish Chauhan

"""
MCP server so Cursor (and other MCP clients) can trigger headless worker jobs.

Install: pip install -r azure_migration_tool/requirements-mcp.txt

Run (stdio — add to Cursor MCP settings):
  python -m azure_migration_tool.mcp_server

When the GUI is open, streamable HTTP MCP starts on http://127.0.0.1:7823/mcp (if mcp is installed).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_MCP_INSTRUCTIONS = (
    "Local-first agent worker (no Azure queue): backup → blob → restore. "
    "Quick path: amt_run_local_agent_workflow → amt_wait_migration_run. "
    "Or: amt_discover_sql_sources → amt_validate_job_json → amt_start_migration_run "
    "(poll amt_get_migration_run / amt_tail_local_events). "
    "Resume: amt_build_resume_job. State: %APPDATA%/AzureMigrationTool/mcp_agent_*.json"
)

DEFAULT_MCP_HTTP_PORT = 7823
DEFAULT_MCP_HTTP_PATH = "/mcp"
DEFAULT_MCP_HELP_PATH = "/help"


def _run_job_dict(job: Dict[str, Any]) -> Dict[str, Any]:
    try:
        from azure_migration_tool.src.orchestration.bulk_local_blob_pipeline import (
            run_bulk_local_backup_blob_restore_job,
        )
    except ImportError:
        from src.orchestration.bulk_local_blob_pipeline import (
            run_bulk_local_backup_blob_restore_job,
        )

    lines: list[str] = []
    try:
        from azure_migration_tool.gui.utils.agent_ops_progress import make_agent_ops_hooks
    except ImportError:
        try:
            from gui.utils.agent_ops_progress import make_agent_ops_hooks
        except ImportError:
            make_agent_ops_hooks = None  # type: ignore[misc, assignment]
            chain_log = None  # type: ignore[misc, assignment]

    run_handle = (job.get("_mcp_run_handle") or "").strip()
    try:
        from azure_migration_tool.src.orchestration.mcp_agent import McpRunRegistry
    except ImportError:
        from src.orchestration.mcp_agent import McpRunRegistry  # type: ignore[no-redef]

    hist_log: Any = lambda _m: None
    progress_callback: Any = None
    # Scheduled/headless runs still update run_history.json (no Tk required).
    if make_agent_ops_hooks is not None:
        hist_log, progress_callback = make_agent_ops_hooks(job)

    def log(msg: str) -> None:
        lines.append(msg)
        hist_log(msg)
        if run_handle:
            McpRunRegistry.append_log(run_handle, str(msg))

    def mcp_progress(database: str, step: str, status: str, detail: str = "") -> None:
        if progress_callback:
            progress_callback(database, step, status, detail)
        if not run_handle:
            return
        percent = None
        if (status or "").lower() == "running":
            try:
                from azure_migration_tool.gui.utils.agent_ops_progress import parse_percent
            except ImportError:
                from gui.utils.agent_ops_progress import parse_percent
            percent = parse_percent(detail)
        McpRunRegistry.update_step(
            run_handle,
            database=database,
            step=step,
            status=status,
            detail=detail,
            percent=percent,
        )

    summary = run_bulk_local_backup_blob_restore_job(
        job, log=log, progress_callback=mcp_progress if run_handle else progress_callback
    )
    summary["_log_tail"] = lines[-50:]
    return summary


def _json_dumps(payload: Any) -> str:
    return json.dumps(payload, indent=2)


def _register_tools(mcp: Any) -> None:
    @mcp.tool()
    def amt_validate_job(job_path: str) -> str:
        """Validate a worker job JSON file without executing it."""
        from azure_migration_tool.worker.__main__ import _load_job, _prepare_job, _validate_job

        path = Path(job_path).expanduser().resolve()
        job = _prepare_job(_load_job(path))
        issues = _validate_job(job)
        payload = {"job_path": str(path), "valid": not issues, "issues": issues}
        return json.dumps(payload, indent=2)

    @mcp.tool()
    def amt_run_bulk_local_backup_blob_restore(
        job_path: str,
        result_path: str = "",
    ) -> str:
        """
        Run bulk local backup → upload to blob → restore from blob (multi-database).

        job_path: path to JSON job file.
        result_path: optional path for result JSON; otherwise uses job output.project_path.
        """
        from azure_migration_tool.worker.__main__ import _load_job

        path = Path(job_path).expanduser().resolve()
        from azure_migration_tool.worker.__main__ import _prepare_job

        job = _prepare_job(_load_job(path))
        job["_run_origin"] = "mcp"
        if result_path:
            out = job.setdefault("output", {})
            if isinstance(out, dict):
                out["result_path"] = str(Path(result_path).expanduser().resolve())
        summary = _run_job_dict(job)
        return json.dumps(summary, indent=2)

    @mcp.tool()
    def amt_run_bulk_job_json(
        job_json: str,
        result_path: str = "",
        strict_validate: bool = True,
        wait_for_completion: bool = True,
        async_run: bool = False,
    ) -> str:
        """
        Run backup → blob → restore from inline JSON.

        strict_validate: reject before backup when restore/upload prerequisites fail.
        async_run: return run_handle immediately; poll with amt_get_migration_run.
        wait_for_completion: when not async_run, block until finished (default true).
        """
        from azure_migration_tool.src.orchestration.mcp_agent import (
            McpRunRegistry,
            prepare_and_validate_job,
            start_agent_migration,
        )

        raw = json.loads(job_json)
        if not isinstance(raw, dict):
            raise ValueError("job_json must be a JSON object.")
        if result_path:
            out = raw.setdefault("output", {})
            if isinstance(out, dict):
                out["result_path"] = str(Path(result_path).expanduser().resolve())

        if strict_validate:
            job, report = prepare_and_validate_job(raw)
            if not report["valid"]:
                return _json_dumps({"status": "rejected", "validation": report})
        else:
            from azure_migration_tool.worker.__main__ import _prepare_job

            job = _prepare_job(raw)
            report = {"valid": True, "issues": [], "warnings": []}
        # ToDO: % of the job to run has issue
        if async_run or not wait_for_completion:
            payload = start_agent_migration(
                job,
                async_mode=True,
                run_job=_run_job_dict,
                origin="mcp",
            )
            return _json_dumps(payload)

        job["_run_origin"] = "mcp"
        summary = _run_job_dict(job)
        return _json_dumps(summary)

    @mcp.tool()
    def amt_list_environment_profiles() -> str:
        """List dev/qa/uat/prod profiles (MI host + storage) from saved organization config."""
        try:
            from azure_migration_tool.gui.utils.environment_profiles import (
                load_environment_profiles,
            )
        except ImportError:
            from gui.utils.environment_profiles import load_environment_profiles
        return json.dumps(load_environment_profiles(), indent=2)

    @mcp.tool()
    def amt_resolve_environment(
        database: str = "",
        restore_server: str = "",
        storage_url: str = "",
        environment: str = "",
    ) -> str:
        """
        Infer dev/qa/uat/prod and return matching MI + blob profile for 3rd-party payloads.
        Pass environment to force; otherwise uses DB name (db22q), hostname tokens (e.g. myapp-uat), URL tokens.
        """
        try:
            from azure_migration_tool.gui.utils.environment_profiles import (
                detect_environment_from_hints,
                get_profile,
            )
        except ImportError:
            from gui.utils.environment_profiles import detect_environment_from_hints, get_profile

        detection = detect_environment_from_hints(
            environment=environment,
            database=database,
            restore_server=restore_server,
            storage_url=storage_url,
        )
        env = detection.get("environment") or "uat"
        prof = get_profile(env) or {}
        try:
            from azure_migration_tool.gui.utils.environment_profiles import resolve_database_catalog
        except ImportError:
            from gui.utils.environment_profiles import resolve_database_catalog
        catalog = resolve_database_catalog(
            database,
            restore_server=restore_server,
            storage_url=storage_url,
        ) if database else None
        payload = {
            "environment": env,
            "detection": detection,
            "catalog": catalog,
            "restore_target": {
                "server": (prof.get("mi_server") or "").strip(),
                "target_managed_instance": bool(prof.get("target_managed_instance", True)),
                "auth": "entra_mfa",
                "user": (prof.get("restore_user") or "").strip(),
            },
            "blob": {
                "profile": env,
                "use_saved_settings": False,
                "auth_mode": (prof.get("blob_auth_mode") or "managed_identity").strip(),
                "storage_account_url": (prof.get("storage_account_url") or "").strip(),
                "container": (prof.get("container") or "sqlbackups").strip(),
                "folder": (prof.get("blob_folder_prefix") or "").strip(),
            },
        }
        return json.dumps(payload, indent=2)

    @mcp.tool()
    def amt_import_job_spreadsheet(file_path: str, prepare_defaults: bool = True) -> str:
        """
        Read a CSV or Excel worker job template (see examples/jobs/worker_job_template.xlsx).
        Returns jobs list; merges org/env defaults when prepare_defaults is true.
        """
        from azure_migration_tool.src.orchestration.job_spreadsheet import read_job_spreadsheet

        jobs = read_job_spreadsheet(file_path)
        if prepare_defaults:
            from azure_migration_tool.worker.__main__ import _prepare_job

            jobs = [_prepare_job(dict(j)) for j in jobs]
        return json.dumps({"job_count": len(jobs), "jobs": jobs}, indent=2)

    @mcp.tool()
    def amt_export_migration_brief(
        output_path: str,
        result_path: str = "",
        job_path: str = "",
    ) -> str:
        """
        Write a redacted migration brief (markdown or .json) for agents/PMs:
        summary, per-DB pipeline, errors, org/env context, run result.
        """
        from azure_migration_tool.src.orchestration.migration_brief import export_migration_brief

        fmt = "json" if output_path.lower().endswith(".json") else "markdown"
        out = export_migration_brief(
            output_path,
            result_path=result_path or None,
            job_path=job_path or None,
            format=fmt,
        )
        return json.dumps({"brief_path": str(out)}, indent=2)

    @mcp.tool()
    def amt_list_run_history(limit: int = 50) -> str:
        """AgentOps: recent pipeline runs (GUI, worker, MCP)."""
        try:
            from azure_migration_tool.gui.utils.run_history import load_run_history, summarize_history
        except ImportError:
            from gui.utils.run_history import load_run_history, summarize_history
        rows = load_run_history(max(1, min(200, int(limit))))
        return json.dumps({"summary": summarize_history(rows), "runs": rows}, indent=2)

    @mcp.tool()
    def amt_resolve_database_catalog(
        database: str,
        restore_server: str = "",
        storage_url: str = "",
    ) -> str:
        """Semantic catalog: owner, application, MI/blob mapping from DB name + profile patterns."""
        try:
            from azure_migration_tool.gui.utils.environment_profiles import resolve_database_catalog
        except ImportError:
            from gui.utils.environment_profiles import resolve_database_catalog
        return json.dumps(
            resolve_database_catalog(
                database,
                restore_server=restore_server,
                storage_url=storage_url,
            ),
            indent=2,
        )

    @mcp.tool()
    def amt_list_playbooks() -> str:
        """List bundled + user playbooks (declarative multi-step agent flows)."""
        from azure_migration_tool.src.orchestration.playbooks import list_playbook_paths, load_playbook

        items = []
        for path in list_playbook_paths():
            try:
                pb = load_playbook(path)
                items.append(
                    {
                        "path": str(path),
                        "playbook_id": pb.get("playbook_id") or pb.get("id"),
                        "name": pb.get("name"),
                        "description": pb.get("description"),
                        "step_count": len(pb.get("steps") or []),
                    }
                )
            except (OSError, json.JSONDecodeError, ValueError):
                continue
        return json.dumps({"playbooks": items}, indent=2)

    @mcp.tool()
    def amt_get_playbook(playbook_path: str) -> str:
        """Load full playbook JSON by file path (see amt_list_playbooks)."""
        from azure_migration_tool.src.orchestration.playbooks import load_playbook

        return json.dumps(load_playbook(playbook_path), indent=2)

    @mcp.tool()
    def amt_run_playbook(
        playbook_path: str,
        variables_json: str = "",
        dry_run: bool = False,
    ) -> str:
        """
        Run a declarative playbook: steps call resolve_environment, prepare_job_payload,
        run_bulk_job_json, validate_job, export_migration_brief, etc.
        variables_json overrides playbook.variables. dry_run skips execute steps.
        """
        from azure_migration_tool.src.orchestration.playbooks import load_playbook, run_playbook

        pb = load_playbook(playbook_path)
        vars_override: Dict[str, Any] = {}
        if variables_json and variables_json.strip():
            vars_override = json.loads(variables_json)
            if not isinstance(vars_override, dict):
                raise ValueError("variables_json must be a JSON object.")
        return json.dumps(run_playbook(pb, variables=vars_override, dry_run=dry_run), indent=2)

    @mcp.tool()
    def amt_validate_job_json(job_json: str) -> str:
        """Strict agent gate: prepare defaults + validate before any backup/upload/restore."""
        from azure_migration_tool.src.orchestration.mcp_agent import prepare_and_validate_job

        raw = json.loads(job_json)
        if not isinstance(raw, dict):
            raise ValueError("job_json must be a JSON object.")
        job, report = prepare_and_validate_job(raw)
        return _json_dumps({"validation": report, "effective_job": job})

    @mcp.tool()
    def amt_get_org_context() -> str:
        """Organization paths, environment profile summary, az-login UPN hint for agents."""
        from azure_migration_tool.src.orchestration.mcp_agent import get_org_context

        return _json_dumps(get_org_context())

    @mcp.tool()
    def amt_discover_sql_sources(server_filter: str = "", limit: int = 50) -> str:
        """SQL servers/databases seen in backup history and run logs (no network probe)."""
        from azure_migration_tool.src.orchestration.mcp_agent import discover_sql_sources

        return _json_dumps(discover_sql_sources(server_filter=server_filter, limit=limit))

    @mcp.tool()
    def amt_list_sql_databases(
        server: str,
        auth: str = "windows",
        user: str = "",
        password: str = "",
        demo_only: bool = False,
        limit: int = 200,
    ) -> str:
        """Live inventory on a SQL instance; optional demo/test name filter."""
        from azure_migration_tool.src.orchestration.mcp_agent import list_sql_databases

        return _json_dumps(
            list_sql_databases(
                server,
                auth=auth,
                user=user,
                password=password,
                demo_only=demo_only,
                limit=limit,
            )
        )

    @mcp.tool()
    def amt_start_migration_run(
        job_json: str,
        async_run: bool = True,
        export_brief: bool = False,
    ) -> str:
        """
        Agent entry: prepare → validate → run. Prefer async_run=true; poll amt_get_migration_run.
        """
        from azure_migration_tool.src.orchestration.mcp_agent import start_agent_migration

        raw = json.loads(job_json)
        if not isinstance(raw, dict):
            raise ValueError("job_json must be a JSON object.")
        payload = start_agent_migration(
            raw,
            async_mode=async_run,
            run_job=_run_job_dict,
            export_brief=export_brief,
            origin="mcp_agent",
        )
        return _json_dumps(payload)

    @mcp.tool()
    def amt_get_migration_run(run_handle: str) -> str:
        """Poll async MCP migration by run_handle (from amt_start_migration_run)."""
        from azure_migration_tool.src.orchestration.mcp_agent import McpRunRegistry

        run = McpRunRegistry.get(run_handle.strip())
        if not run:
            return _json_dumps({"ok": False, "error": "unknown run_handle"})
        return _json_dumps({"ok": True, "run": run})

    @mcp.tool()
    def amt_list_migration_runs(limit: int = 30) -> str:
        """Recent async MCP migration handles."""
        from azure_migration_tool.src.orchestration.mcp_agent import McpRunRegistry

        return _json_dumps(McpRunRegistry.list_runs(limit=limit))

    @mcp.tool()
    def amt_cancel_migration_run(run_handle: str) -> str:
        """Request cancel for a queued or running async migration."""
        from azure_migration_tool.src.orchestration.mcp_agent import McpRunRegistry

        return _json_dumps(McpRunRegistry.cancel(run_handle.strip()))

    @mcp.tool()
    def amt_check_environment_profiles() -> str:
        """Validate dev/qa/uat/prod profiles vs blob↔MI pairings (run before migrations)."""
        from azure_migration_tool.src.orchestration.profile_pairing import check_environment_profiles

        return _json_dumps(check_environment_profiles())

    @mcp.tool()
    def amt_run_local_agent_workflow(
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
    ) -> str:
        """
        Local agent pilot: org defaults + env profile + validate → async run.
        No Azure Service Bus/Cosmos; poll with amt_wait_migration_run.
        """
        from azure_migration_tool.src.orchestration.mcp_agent import run_local_agent_workflow

        return _json_dumps(
            run_local_agent_workflow(
                source_server=source_server,
                database=database,
                environment=environment,
                restore_user=restore_user,
                async_run=async_run,
                export_brief=export_brief,
                resume_from_result_path=resume_from_result_path,
                allow_drop_existing=allow_drop_existing,
                schema_validation=schema_validation,
                data_validation=data_validation,
                run_job=_run_job_dict,
            )
        )

    @mcp.tool()
    def amt_wait_migration_run(
        run_handle: str,
        timeout_sec: int = 90,
        poll_interval_sec: float = 2.0,
    ) -> str:
        """Block up to timeout_sec polling local mcp_agent_runs.json (agent-friendly wait)."""
        from azure_migration_tool.src.orchestration.mcp_agent import wait_migration_run

        return _json_dumps(
            wait_migration_run(
                run_handle.strip(),
                timeout_sec=timeout_sec,
                poll_interval_sec=poll_interval_sec,
            )
        )

    @mcp.tool()
    def amt_tail_local_events(run_handle: str = "", limit: int = 40) -> str:
        """Tail local JSONL agent events (replaces cloud Event Grid for now)."""
        from azure_migration_tool.src.orchestration.mcp_agent import tail_local_events

        return _json_dumps(tail_local_events(run_handle=run_handle, limit=limit))

    @mcp.tool()
    def amt_build_resume_job(
        result_path: str,
        steps_json: str = "",
        restore_user: str = "",
    ) -> str:
        """
        Build a retry job from a prior result JSON (e.g. backup+upload ok, restore failed).
        steps_json: JSON array like ["restore"] or ["upload","restore"].
        """
        from azure_migration_tool.src.orchestration.mcp_agent import build_resume_job

        steps: list[str] = []
        if steps_json and steps_json.strip():
            parsed = json.loads(steps_json)
            if isinstance(parsed, list):
                steps = [str(s) for s in parsed]
        return _json_dumps(build_resume_job(result_path, steps=steps or None, restore_user=restore_user))

    @mcp.tool()
    def amt_get_mcp_help() -> str:
        """Same content as GET http://127.0.0.1:7823/help (for stdio MCP clients)."""
        from azure_migration_tool.src.orchestration.mcp_help import build_mcp_help_payload

        return _json_dumps(build_mcp_help_payload())

    @mcp.tool()
    def amt_run_schema_validation(result_path: str, job_path: str = "") -> str:
        """
        Compare source vs restored target schema after a pipeline run.
        Writes reports under worker_jobs/<job_id>/validation/schema/ and updates result JSON.
        """
        from azure_migration_tool.src.orchestration.agent_validation import (
            run_validation_from_result_path,
        )

        return _json_dumps(
            run_validation_from_result_path(
                result_path,
                schema=True,
                data=False,
                job_path=job_path,
            )
        )

    @mcp.tool()
    def amt_run_data_validation(result_path: str, job_path: str = "") -> str:
        """
        Row-count validation after restore. Artifacts: worker_jobs/<job_id>/validation/data/.
        """
        from azure_migration_tool.src.orchestration.agent_validation import (
            run_validation_from_result_path,
        )

        return _json_dumps(
            run_validation_from_result_path(
                result_path,
                schema=False,
                data=True,
                job_path=job_path,
            )
        )

    @mcp.tool()
    def amt_prepare_job_payload(job_json: str) -> str:
        """
        Merge organization + environment defaults into a job payload without running it.
        Returns effective_job (all fields filled), what came from payload vs defaults.
        """
        from azure_migration_tool.worker.__main__ import _prepare_job

        raw = json.loads(job_json)
        if not isinstance(raw, dict):
            raise ValueError("job_json must be a JSON object.")
        effective = _prepare_job(raw)
        return json.dumps(
            {
                "effective_job": effective,
                "hint": "Send minimal payload; omitted fields use Organization setup + environment profiles.",
            },
            indent=2,
        )


def _register_help_route(server: Any) -> None:
    if not hasattr(server, "custom_route"):
        return
    from starlette.requests import Request
    from starlette.responses import JSONResponse, PlainTextResponse, Response

    from azure_migration_tool.src.orchestration.mcp_help import build_mcp_help_payload

    @server.custom_route(DEFAULT_MCP_HELP_PATH, methods=["GET"], name="mcp_help")
    async def mcp_help_handler(request: Request) -> Response:
        fmt = (request.query_params.get("format") or "json").strip().lower()
        payload = build_mcp_help_payload(
            host=(request.client.host if request.client else "127.0.0.1")
            if request.url.hostname in ("127.0.0.1", "localhost")
            else (request.url.hostname or "127.0.0.1"),
            port=request.url.port or DEFAULT_MCP_HTTP_PORT,
        )
        if fmt in ("text", "md", "markdown"):
            body = payload.get("full_documentation_markdown") or payload.get("instructions_summary") or ""
            if not body:
                body = _json_dumps(payload)
            return PlainTextResponse(body, media_type="text/markdown; charset=utf-8")
        return JSONResponse(payload)


def create_mcp_server() -> Optional[Any]:
    """Return a configured MCP server, or None if the mcp package is not installed."""
    try:
        from mcp.server.mcpserver import MCPServer

        server = MCPServer("azure-migration-tool", instructions=_MCP_INSTRUCTIONS)
    except ImportError:
        try:
            from mcp.server.fastmcp import FastMCP

            server = FastMCP("azure-migration-tool", instructions=_MCP_INSTRUCTIONS)
        except ImportError:
            return None
    _register_tools(server)
    _register_help_route(server)
    return server


def mcp_http_url(host: str = "127.0.0.1", port: int = DEFAULT_MCP_HTTP_PORT) -> str:
    return f"http://{host}:{port}{DEFAULT_MCP_HTTP_PATH}"


def main() -> None:
    server = create_mcp_server()
    if server is None:
        raise SystemExit(
            "MCP package not installed.\n"
            "Run: pip install -r azure_migration_tool/requirements-mcp.txt"
        )
    server.run(transport="stdio")


if __name__ == "__main__":
    main()
