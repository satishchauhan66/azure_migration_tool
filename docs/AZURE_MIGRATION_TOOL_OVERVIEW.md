# Azure Migration Tool — overview (agentic workflow & MCP)

The **Azure Migration Tool** is a Windows desktop app for moving SQL Server workloads to **Azure SQL Managed Instance**. It supports multi-database backup (UNC), upload to **Azure Blob**, restore on MI, schema and data validation, **MI PITR** restore, BCP paths, and spreadsheet-driven **Prerequisites** checks. **Organization setup** (Tools menu) stores blob auth, backup UNC, project paths, and **environment profiles** (dev / qa / uat / prod) so each job does not re-enter MI hostnames and storage URLs.

## What operators use today

- **Prerequisites (multi-DB):** Fast connectivity—source SQL, destination MI, blob, UNC—then optional start of migration for passing rows.
- **Local Backup / Restore from Blob:** Bulk backup → AzCopy → `RESTORE FROM URL` on MI.
- **AgentOps — Run history:** Live step progress, logs, and **retry failed step only** (backup, upload, or restore) from saved `result.json`.
- **Agent Workflow:** Build and run headless worker jobs from the GUI without hand-editing JSON.
- **Restore safety & traceability:** One confirmation for conflicting destination databases; restore progress from SQL DMVs; `run_id` and provenance with an auto **migration brief** on failure.
- **Transaction CDC sync (phase 1):** Non-destructive pre-flight for on-prem **transactional replication** toward MI (replication installed, Agent running, network, UNC, table PK checks).

## Headless worker

The same bulk pipeline runs without the GUI:

```powershell
python -m azure_migration_tool.worker validate --job C:\path\to\job.json
python -m azure_migration_tool.worker run --job C:\path\to\job.json
```

Jobs combine spreadsheet rows, org defaults, and environment resolution. See [worker/HEADLESS_WORKER.md](worker/HEADLESS_WORKER.md) and [worker/JOB_PAYLOAD.md](worker/JOB_PAYLOAD.md).

## Agentic workflow (no hand-built job JSON)

An external **AI agent** (Cursor, Claude Desktop, etc.) can run migrations end-to-end on the worker PC:

1. **`amt_check_environment_profiles`** — catch MI/blob mismatches early  
2. **`amt_get_org_context`** — UNC, blob prefix, Entra hint (no asking the user for paths)  
3. **`amt_discover_sql_sources`** or **`amt_list_sql_databases`** — pick server and database  
4. **`amt_run_local_agent_workflow`** — validate, merge defaults, start **async** run  
5. **`amt_wait_migration_run`** / **`amt_tail_local_events`** — poll progress  
6. **`amt_build_resume_job`** + **`amt_start_migration_run`** — resume partial failures  
7. **`amt_export_migration_brief`** — shareable summary  

State is **local** (`%APPDATA%\AzureMigrationTool\`): `mcp_agent_runs.json`, `mcp_agent_events.jsonl`, `run_history.json`. **Playbooks** add declarative multi-step flows (`amt_run_playbook`).

## MCP server

Install `requirements-mcp.txt`. With the GUI open, MCP listens at **`http://127.0.0.1:7823/mcp`** (see `%APPDATA%\AzureMigrationTool\mcp_endpoint.json`). Stdio mode: `python -m azure_migration_tool.mcp_server`. About **25 `amt_*` tools** cover validation, spreadsheets, org context, discovery, runs, cancel, resume, playbooks, and help (`GET /help`, **`amt_get_mcp_help`**).

Setup, prompts, and verify steps: [worker/MCP_USER_GUIDE.md](worker/MCP_USER_GUIDE.md). Smoke test: `python azure_migration_tool/scripts/mcp_agent_e2e_test.py`.

## Design choices

- **Worker on Windows** near source SQL and UNC; Entra via `az login` and MI ODBC.  
- **Idempotent retries** at step level, not full re-backup unless needed.  
- **GUI and MCP share** the same worker and org settings—agents and humans see the same runs in AgentOps.

For deeper worker and MCP detail, use the linked docs under `docs/worker/`.