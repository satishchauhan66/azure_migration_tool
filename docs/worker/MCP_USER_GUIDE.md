# MCP migration guide — how to connect and which prompts to use

This guide is for **humans and AI agents** (Cursor, Codex, Antigravity, Claude Desktop, etc.) running migrations through the Azure Migration Tool MCP server.

## Prerequisites (one-time per worker PC)

1. **Windows** machine that can reach source SQL, UNC backup share, Azure Blob, and target MI.
2. Install dependencies:
   ```powershell
   pip install -r azure_migration_tool/requirements.txt
   pip install -r azure_migration_tool/requirements-mcp.txt
   ```
3. Open the **desktop app** once → **Tools → Organization setup**:
   - Blob storage URL / auth
   - Backup UNC path
   - Project folder + blob folder prefix
   - **Environment profiles** (dev / qa / uat / prod): MI hostname + storage per env
4. In a terminal: **`az login`** (same user you use for AzCopy / MI restore).
5. Optional: set **`restore_user`** on each environment profile (else MCP uses `az login` UPN).

## Connect MCP

### Option A — HTTP (recommended while GUI is open)

The app starts MCP on **`http://127.0.0.1:7823/mcp`**.  
Endpoint file: `%APPDATA%\AzureMigrationTool\mcp_endpoint.json`

**Cursor / Claude Desktop / similar:**

```json
{
  "mcpServers": {
    "azure-migration-tool": {
      "url": "http://127.0.0.1:7823/mcp"
    }
  }
}
```

### Option B — stdio (no GUI)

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

Restart the IDE after changing MCP settings. **Restart the desktop app** after upgrading the tool so HTTP MCP loads new tools (e.g. `amt_check_environment_profiles`).

## Quick discovery (browser or curl)

```text
GET http://127.0.0.1:7823/help
GET http://127.0.0.1:7823/help?format=markdown
```

Returns JSON with client config, tool flow, and copy-paste **agent prompts**.  
Also in MCP: tool **`amt_get_mcp_help`** (stdio clients).

## Verify MCP

```powershell
cd C:\path\to\azure_migration_tool
python azure_migration_tool\scripts\mcp_agent_e2e_test.py --list-only
```

You should see **25 tools** including `amt_run_local_agent_workflow`.

## Recommended tool order (agents)

| Step | Tool | Purpose |
|------|------|---------|
| 0 | `amt_check_environment_profiles` | Fix MI/blob mismatches before migrating |
| 1 | `amt_get_org_context` | UNC, blob prefix, project path, Entra hint |
| 2 | `amt_discover_sql_sources` | Pick server + demo DB from history |
| 2b | `amt_list_sql_databases` | Live list if server already known |
| 3 | `amt_run_local_agent_workflow` | Build job + validate + start async run |
| 4 | `amt_wait_migration_run` | Wait up to N seconds |
| 4b | `amt_tail_local_events` | Step-level progress |
| 5 | `amt_build_resume_job` | Retry failed step from `result_path` |
| 6 | `amt_export_migration_brief` | PM-friendly summary |

State files (local, no cloud queue):

- `%APPDATA%\AzureMigrationTool\mcp_agent_runs.json`
- `%APPDATA%\AzureMigrationTool\mcp_agent_events.jsonl`
- `%APPDATA%\AzureMigrationTool\run_history.json`

## Copy-paste prompts

### Prompt 1 — discover and migrate (no job JSON)

```
You have MCP server azure-migration-tool.

1. Call amt_check_environment_profiles and report any issues.
2. Call amt_discover_sql_sources with limit 20; pick one demo_candidates database.
3. Call amt_run_local_agent_workflow with that source_server and database (environment blank).
4. Call amt_wait_migration_run with the run_handle and timeout_sec 300.
5. If status is not success, call amt_build_resume_job on result_path and amt_start_migration_run.
6. Summarize status, result_path, and errors.
```

### Prompt 2 — known server and database

```
Use azure-migration-tool MCP to migrate:
- source_server: db-surveydesign-test
- database: MassEditHangFire_PreProd
- environment: qa

Run amt_run_local_agent_workflow, then amt_wait_migration_run (300s).
Do not ask me for UNC paths or blob URLs — use amt_get_org_context.
```

### Prompt 3 — overwrite existing target DB (destructive)

```
Migrate with allow_drop_existing true only for database MyDb on server SQL01.
Confirm in your reply that drop-and-restore is enabled before calling MCP.
Use amt_run_local_agent_workflow(..., allow_drop_existing=true).
```

### Prompt 4 — spreadsheet / many DBs

```
Import jobs from C:\path\to\worker_job_template.xlsx with amt_import_job_spreadsheet.
For each job, amt_validate_job_json then amt_start_migration_run with async_run true.
Poll amt_list_migration_runs until all complete.
```

### Prompt 5 — playbook

```
amt_list_playbooks, then amt_run_playbook with variables_json containing job_json for one database.
```

## Parameters cheat sheet

**`amt_run_local_agent_workflow`**

| Parameter | Meaning |
|-----------|---------|
| `source_server` | SQL Server hostname / instance |
| `database` | Single database name |
| `environment` | `dev` / `qa` / `uat` / `prod` (empty = infer from DB name) |
| `restore_user` | Entra UPN (empty = az login) |
| `async_run` | `true` (default) — returns `run_handle` |
| `allow_drop_existing` | `true` — same as confirming drop in Prerequisites |
| `resume_from_result_path` | Retry from prior `*_result.json` |

**`amt_run_bulk_job_json`**

| Parameter | Meaning |
|-----------|---------|
| `strict_validate` | `true` — block before backup if invalid |
| `async_run` | `true` — non-blocking |

## Fixing profile / restore errors

If restore fails with **Access is denied** on blob URL:

1. Call **`amt_check_environment_profiles`**.
2. In GUI, align **MI hostname** with **storage account** for that environment, **or** add to `organization_settings.json`:

```json
{
  "blob_mi_pairings": {
    "pgsdbbackupeus2q.blob.core.windows.net": "route66-qa-eus2-sqlmi-02.28065f71d854.database.windows.net"
  }
}
```

If restore says **database already exists**: rerun with **`allow_drop_existing: true`** (destructive) or pick another target name.

## Smoke test (full pipeline)

```powershell
python azure_migration_tool\scripts\mcp_agent_e2e_test.py ^
  --server db-surveydesign-test ^
  --database MassEditHangFire_PreProd ^
  --environment qa ^
  --wait-sec 240
```

## Related docs

- [HEADLESS_WORKER.md](HEADLESS_WORKER.md) — CLI, job JSON, skip steps  
- [JOB_PAYLOAD.md](JOB_PAYLOAD.md) — job field reference  
- [MIGRATION_TIME_IMPROVEMENTS.md](../MIGRATION_TIME_IMPROVEMENTS.md)