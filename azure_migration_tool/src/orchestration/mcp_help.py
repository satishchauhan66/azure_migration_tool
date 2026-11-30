# Author: Satish Chauhan

"""GET /help payload: MCP connection + agent prompts (discovery without reading docs)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

try:
    from azure_migration_tool.mcp_server import (
        DEFAULT_MCP_HTTP_PATH,
        DEFAULT_MCP_HTTP_PORT,
        _MCP_INSTRUCTIONS,
        mcp_http_url,
    )
except ImportError:
    from mcp_server import (  # type: ignore[no-redef]
        DEFAULT_MCP_HTTP_PATH,
        DEFAULT_MCP_HTTP_PORT,
        _MCP_INSTRUCTIONS,
        mcp_http_url,
    )

_DOC_REL = Path("docs/worker/MCP_USER_GUIDE.md")


def mcp_help_url(host: str = "127.0.0.1", port: int = DEFAULT_MCP_HTTP_PORT) -> str:
    return f"http://{host}:{port}/help"


def _agent_prompts() -> List[Dict[str, str]]:
    return [
        {
            "id": "discover_and_migrate",
            "title": "Discover + migrate (no job JSON)",
            "prompt": (
                "Use azure-migration-tool MCP. Call amt_check_environment_profiles, "
                "amt_discover_sql_sources (limit 20), pick a demo_candidates DB, "
                "amt_run_local_agent_workflow(source_server, database), "
                "amt_wait_migration_run(run_handle, timeout_sec=300). "
                "On failure: amt_build_resume_job + amt_start_migration_run. "
                "Summarize status, result_path, errors."
            ),
        },
        {
            "id": "known_database",
            "title": "Known server + database",
            "prompt": (
                "Run amt_run_local_agent_workflow with source_server and database "
                "(environment qa/uat if needed), then amt_wait_migration_run. "
                "Use amt_get_org_context for paths — do not ask the user for UNC/blob URLs."
            ),
        },
        {
            "id": "overwrite_target",
            "title": "Drop existing target DB (destructive)",
            "prompt": (
                "Migrate with amt_run_local_agent_workflow(..., allow_drop_existing=true). "
                "Confirm destructive drop in your reply before calling MCP."
            ),
        },
    ]


def build_mcp_help_payload(
    *,
    host: str = "127.0.0.1",
    port: int = DEFAULT_MCP_HTTP_PORT,
) -> Dict[str, Any]:
    mcp_url = mcp_http_url(host, port)
    help_url = mcp_help_url(host, port)
    repo_doc = _DOC_REL
    full_doc = ""
    try:
        root = Path(__file__).resolve().parents[3]
        doc_path = root / _DOC_REL
        if doc_path.is_file():
            full_doc = doc_path.read_text(encoding="utf-8")
            repo_doc = str(doc_path)
    except OSError:
        pass

    return {
        "service": "azure-migration-tool",
        "mcp_protocol_url": mcp_url,
        "mcp_path": DEFAULT_MCP_HTTP_PATH,
        "help_url": help_url,
        "help_query_params": {
            "format": "json | text | markdown (default json)",
        },
        "instructions_summary": _MCP_INSTRUCTIONS,
        "prerequisites": [
            "Windows worker PC with source SQL, UNC backup, blob, target MI",
            "GUI Organization wizard + environment profiles (one-time)",
            "az login on the worker PC",
            "pip install -r azure_migration_tool/requirements-mcp.txt",
        ],
        "mcp_client_config_http": {
            "mcpServers": {
                "azure-migration-tool": {"url": mcp_url},
            }
        },
        "mcp_client_config_stdio": {
            "mcpServers": {
                "azure-migration-tool": {
                    "command": "python",
                    "args": ["-m", "azure_migration_tool.mcp_server"],
                    "cwd": "<path-to-repo>",
                }
            }
        },
        "recommended_tool_flow": [
            "amt_check_environment_profiles",
            "amt_get_org_context",
            "amt_discover_sql_sources | amt_list_sql_databases",
            "amt_run_local_agent_workflow",
            "amt_wait_migration_run | amt_tail_local_events",
            "amt_build_resume_job (on partial failure)",
        ],
        "agent_prompts": _agent_prompts(),
        "stdio_fallback_tool": "amt_get_mcp_help",
        "full_documentation_path": repo_doc,
        "full_documentation_markdown": full_doc,
    }