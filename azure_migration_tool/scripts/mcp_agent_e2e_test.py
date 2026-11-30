#!/usr/bin/env python
"""E2E test: external agent can migrate via MCP with no manual job JSON."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

DEFAULT_URL = "http://127.0.0.1:7823/mcp"


async def call_tool(session: ClientSession, name: str, args: dict) -> Any:
    result = await session.call_tool(name, args)
    texts = [b.text for b in result.content if hasattr(b, "text")]
    if not texts:
        return None
    raw = "\n".join(texts)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


async def run_e2e(
    url: str,
    server: str,
    database: str,
    environment: str,
    wait_sec: int,
    list_only: bool,
) -> int:
    async with streamable_http_client(url) as streams:
        read, write = streams[0], streams[1]
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            names = sorted(t.name for t in tools.tools)
            print("=== MCP tools ({}) ===".format(len(names)))
            for n in names:
                print(" ", n)

            need = {
                "amt_get_org_context",
                "amt_discover_sql_sources",
                "amt_run_local_agent_workflow",
                "amt_wait_migration_run",
            }
            missing = need - set(names)
            if missing:
                print("FAIL: missing tools:", ", ".join(sorted(missing)))
                print("Restart GUI or MCP server to load latest code.")
                return 2

            ctx = await call_tool(session, "amt_get_org_context", {})
            print("\n=== org context (agent needs no paths in prompt) ===")
            print(json.dumps(ctx, indent=2)[:1200])

            disc = await call_tool(session, "amt_discover_sql_sources", {"limit": 15})
            print("\n=== discover_sql_sources (sample) ===")
            print(json.dumps(disc, indent=2)[:1500])

            if list_only:
                return 0

            pick_server = server or ""
            pick_db = database or ""
            if not pick_server or not pick_db:
                for row in (disc or {}).get("servers") or []:
                    demos = row.get("demo_candidates") or []
                    if demos:
                        pick_server = row.get("server") or pick_server
                        pick_db = demos[0]
                        break
            if not pick_server or not pick_db:
                print("FAIL: no server/database — pass --server and --database")
                return 2

            print(f"\n=== run_local_agent_workflow: {pick_server} / {pick_db} env={environment} ===")
            started = await call_tool(
                session,
                "amt_run_local_agent_workflow",
                {
                    "source_server": pick_server,
                    "database": pick_db,
                    "environment": environment,
                    "async_run": True,
                    "export_brief": False,
                },
            )
            print(json.dumps(started, indent=2)[:2000])

            if (started or {}).get("status") == "rejected":
                print("FAIL: validation rejected")
                return 2

            handle = ((started or {}).get("async") or {}).get("run_handle") or ""
            if not handle:
                print("FAIL: no run_handle")
                return 2

            print(f"\n=== wait_migration_run ({wait_sec}s) handle={handle} ===")
            waited = await call_tool(
                session,
                "amt_wait_migration_run",
                {
                    "run_handle": handle,
                    "timeout_sec": wait_sec,
                    "poll_interval_sec": 2.0,
                },
            )
            print(json.dumps(waited, indent=2)[:2500])

            events = await call_tool(
                session, "amt_tail_local_events", {"run_handle": handle, "limit": 15}
            )
            print("\n=== tail_local_events ===")
            print(json.dumps(events, indent=2)[:1200])

            completed = bool((waited or {}).get("completed"))
            run = (waited or {}).get("run") or {}
            summary = (run.get("summary_status") or "").lower()
            if completed and summary == "success":
                print("\nPASS: agent workflow completed successfully")
                print("result_path:", run.get("result_path"))
                return 0
            if completed:
                print("\nPARTIAL/FAIL: completed with status", summary)
                print("errors:", run.get("errors"))
                return 1
            print("\nTIMEOUT: still running — poll amt_get_migration_run", handle)
            return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Test MCP local agent migration")
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--server", default="")
    ap.add_argument("--database", default="")
    ap.add_argument("--environment", default="qa")
    ap.add_argument("--wait-sec", type=int, default=180)
    ap.add_argument("--list-only", action="store_true", help="Only list tools and discovery")
    args = ap.parse_args()
    return asyncio.run(
        run_e2e(
            args.url,
            args.server,
            args.database,
            args.environment,
            args.wait_sec,
            args.list_only,
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())