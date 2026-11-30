# Headless worker (CLI + MCP)

For **why** the current design reduces migration wall-clock time (phased batch vs per-DB pipeline, diagrams), see [MIGRATION_TIME_IMPROVEMENTS.md](../MIGRATION_TIME_IMPROVEMENTS.md).

Run the **Local Backup (multiple databases)** flow without the GUI:

1. **Backup** selected databases to disk  
2. **Upload** all `.bak` files to Azure Blob (structured paths per DB)  
3. **Restore** each database on the target Azure SQL / MI instance from blob  

## CLI

From the repository root (after `pip install -r azure_migration_tool/requirements.txt`):

```powershell
python -m azure_migration_tool.worker validate --job C:\path\to\job.json
python -m azure_migration_tool.worker run --job C:\path\to\job.json --json-stdout
```

Exit codes: `0` success, `1` completed with errors, `2` failed / invalid job.

Copy and edit `azure_migration_tool/examples/jobs/bulk_local_blob_restore.example.json`.

**Payload + defaults:** see [JOB_PAYLOAD.md](JOB_PAYLOAD.md). Use MCP `amt_prepare_job_payload` to preview the merged job before run.

**CSV / Excel:** `examples/jobs/worker_job_template.csv` (and `.xlsx` via **Agent Workflow → Sample template…**). MCP: `amt_import_job_spreadsheet`.

`local_backup.path` must be a folder (or `.bak` file) on the **SQL Server instance**—use a **UNC share** both SQL Server and this PC can access (same as Tools → Local Backup), not your laptop’s `D:\` unless SQL runs locally.

### Blob settings (one-time in UI)

**Tools → Organization setup** — wizard: (1) Azure Blob, (2) backup UNC, (3) project folder & blob prefix. Jobs can use empty `"local_backup": {"path": ""}` and `"blob": {}`; worker fills from saved settings on that PC.

### Skip steps

Upload/restore only (backups already done):

```json
{
  "steps": { "backup": false, "upload": true, "restore": true },
  "backup_runs": [
    {
      "database": "MyDb",
      "run_id": "20260412_120000",
      "files": ["D:\\SqlBackups\\...\\MyDb_part01of01.bak"]
    }
  ],
  "blob": { ... },
  "restore_target": { ... }
}
```

**Full setup, MCP config, and copy-paste agent prompts:** [MCP_USER_GUIDE.md](MCP_USER_GUIDE.md)

## MCP (Cursor and other clients)

```powershell
pip install -r azure_migration_tool/requirements-mcp.txt
```

Uses MCP Python SDK **2.x** (`MCPServer`). SDK 1.x (`FastMCP`) still works if already installed.

**Cursor** → Settings → MCP → add server:

```json
{
  "mcpServers": {
    "azure-migration-tool": {
      "command": "python",
      "args": [
        "-m",
        "azure_migration_tool.mcp_server"
      ],
      "cwd": "C:\\Users\\YOU\\Desktop\\program\\github\\azure_migration_tool"
    }
  }
}
```

Tools exposed:

| Tool | Purpose |
|------|---------|
| `amt_check_environment_profiles` | MI/blob pairing issues before migrate |
| `amt_get_org_context` | Org paths, env profiles, az-login UPN hint |
| `amt_discover_sql_sources` | Servers/DBs from backup history + run logs |
| `amt_list_sql_databases` | Live SQL inventory (optional demo filter) |
| `amt_validate_job` / `amt_validate_job_json` | Pre-flight gate (Entra user before backup) |
| `amt_prepare_job_payload` | Merge org/env defaults |
| `amt_start_migration_run` | Validate → async run (`amt_get_migration_run` to poll) |
| `amt_build_resume_job` | Retry failed steps from `result.json` |
| `amt_run_bulk_local_backup_blob_restore` | Run from job file path |
| `amt_run_bulk_job_json` | Inline JSON (`async_run`, `strict_validate`) |
| `amt_run_playbook` | Declarative multi-step flows |

The worker must run on **Windows** on a machine that can reach source SQL, blob storage, and the target server (ODBC, azcopy, Entra sign-in as needed).

### Environment profiles (dev / qa / uat / prod)

Saved in `%APPDATA%\\AzureMigrationTool\\environment_profiles.json` (wizard step 4). Jobs and MCP infer environment from:

- `job.environment` (explicit)
- MI hostname (`myapp-uat-…` → uat)
- DB name suffix letter (`db22q` → qa, `db22u` → uat, `db22p` → prod, `db22d` → dev)

**MCP (HTTP port 7823 when GUI is open):**

- `amt_resolve_environment(database, restore_server, storage_url, environment)` — build `restore_target` + `blob` for payloads
- `amt_list_environment_profiles()` — read saved profiles

### GUI auto-start

When the desktop app opens (and `mcp` is installed), it starts **streamable HTTP** MCP on `http://127.0.0.1:7823/mcp`.  
**Help / prompts:** `GET http://127.0.0.1:7823/help` (or `?format=markdown`).  
Endpoint is also written to `%APPDATA%\\AzureMigrationTool\\mcp_endpoint.json` (`help_url` included). Disable with `AZURE_MIGRATION_TOOL_DISABLE_MCP=1`.

### Local-first agent workflow (no Azure infra)

Uses only files on this PC:

| File | Purpose |
|------|---------|
| `mcp_agent_runs.json` | Async run handles, progress, log tail |
| `mcp_agent_events.jsonl` | Step/run events for agents |
| `run_history.json` | Same history as AgentOps dashboard |

**Suggested agent sequence**

1. `amt_get_org_context` — UNC path, blob prefix, az-login UPN  
2. `amt_discover_sql_sources` or `amt_list_sql_databases` — pick a demo DB  
3. `amt_run_local_agent_workflow(source_server, database, environment=qa)` — validate + queue run  
4. `amt_wait_migration_run(run_handle)` or `amt_tail_local_events(run_handle)` — observe  
5. On partial failure: `amt_build_resume_job(result_path, steps_json='["restore"]')` → `amt_start_migration_run`

No Service Bus, Cosmos, or Key Vault required; blob/MI still use your existing Azure storage and `az login`.

### Any external agent (Codex, Antigravity, Claude, etc.)

**One-time on the worker PC:** run the GUI Organization wizard once, save environment profiles, `az login`, keep the app open (or run stdio MCP).

**Agent MCP config (HTTP — while GUI is running):**

```json
{
  "mcpServers": {
    "azure-migration-tool": {
      "url": "http://127.0.0.1:7823/mcp"
    }
  }
}
```

**stdio (no GUI):**

```json
{
  "mcpServers": {
    "azure-migration-tool": {
      "command": "python",
      "args": ["-m", "azure_migration_tool.mcp_server"],
      "cwd": "C:\\Users\\YOU\\Desktop\\program\\github\\azure_migration_tool"
    }
  }
}
```

**Minimal prompt an agent can use (no paths, no job JSON):**

> Call `amt_discover_sql_sources`, pick a `demo_candidates` database, then `amt_run_local_agent_workflow` with `source_server` and `database`, then `amt_wait_migration_run`. On failure use `amt_build_resume_job`.

**Smoke test script (same as an agent would do):**

```powershell
python azure_migration_tool/scripts/mcp_agent_e2e_test.py --list-only
python azure_migration_tool/scripts/mcp_agent_e2e_test.py --server db-surveydesign-test --database SurveyFormExport_PreProd --environment qa
```

## Agent flow

1. External agent (Cursor, script, pipeline) writes `job.json`.  
2. Calls CLI or MCP `amt_run_bulk_local_backup_blob_restore`.  
3. Reads `result_path` / stdout JSON (`status`, `steps`, `errors`, `backup_runs`).  
4. Decides next action (retry, ticket update, validation job).

### GUI tester

**Tools → Agent Workflow (backup → blob → restore)** opens the same job document in a Toplevel window: build or load JSON, validate, run, and save under `worker_jobs/` for MCP/CLI.
