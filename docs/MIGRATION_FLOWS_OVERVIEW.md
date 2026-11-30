# Azure Migration Tool — flows at a glance

Plain-language summary of **what you can do**. No technical or coding background needed.

## One-time setup

Use **Organization setup** to save backup folder location, Azure storage, Managed Instance targets per environment (dev, QA, UAT, prod), and Azure sign-in. Later jobs reuse these settings on the same PC.

## Flow 1 — Prerequisites (check first)

For each database (often from a spreadsheet), verify source connection, destination reachability, backup folder access, and blob storage—**without copying data**. Fix failures, then migrate only rows that pass—or send passing rows straight into the agentic migration flow below.

## Flow 2 — Move a database (backup → cloud → restore)

Standard lift-and-shift: SQL Server backs up to a shared folder, files upload to Azure Blob, then restore onto Azure Managed Instance. Works for one DB or many; progress and history are tracked.

## Flow 3 — AgentOps (monitor and retry)

View current and past runs with live backup/upload/restore progress and logs. If one step fails, **retry that step only** instead of restarting the whole job. The same history is what humans and AI assistants see after an agentic run.

## Flow 4 — Agentic workflow (what we built)

**Goal:** A person or an AI assistant can run a full migrate **without hand-building job files** or retyping UNC paths, blob URLs, and MI hostnames every time.

### Human path (no AI)

- **Tools → Agent Workflow:** Pick source server and database (or load from a spreadsheet), choose environment (e.g. QA), validate, then run. The tool merges **Organization setup** and **environment profiles** into one job and starts backup → upload → restore on the worker PC.
- **Tools → Prerequisites → Start migration** (for rows that passed): Same pipeline, one row at a time or in parallel, with staggered starts so AgentOps shows every job.
- **Tools → AgentOps:** Watch the run; use **retry failed step** if upload or restore fails but backup already succeeded.

### AI assistant path (MCP)

When the desktop app is open, a local **MCP bridge** lets tools like Cursor drive the **same** worker:

1. **Sanity-check environments** — Confirm QA/UAT/prod profiles point at the right MI and storage before any data moves.
2. **Read organization context** — Backup share, blob container, project folder, and who is signed in to Azure (so the assistant does not ask you for paths).
3. **Discover work** — Suggest servers and databases from past runs, or list databases on a server you name.
4. **Start migration** — One call builds the job, validates connections, and starts the run **in the background** on your PC.
5. **Wait and watch** — Poll until finished or timed out; optional live event tail for step-by-step progress (same as AgentOps logs).
6. **Recover** — If only one phase failed, build a **resume** job (e.g. upload+restore only) and start again without redoing a good backup.
7. **Report** — Export a short **migration brief** for status emails or handoff.

**Playbooks** (optional): Named multi-step recipes the assistant can run for repeatable scenarios (e.g. demo or pipeline migrations).

**Where state lives:** Run handles, events, and history are stored **on the worker PC** (not a cloud orchestrator). Guides and copy-paste prompts live in `docs/worker/MCP_USER_GUIDE.md`.

### How agentic ties to other flows

| Step | Flow |
|------|------|
| Prove connectivity first | Prerequisites |
| Execute migrate | Agent Workflow or AI **run local agent workflow** |
| Observe / retry | AgentOps |
| Document outcome | Migration brief (human or AI) |

## Flow 5 — MI point-in-time restore (PITR)

Restore a database **already on** Managed Instance to an earlier time within Azure’s retention—not a full move from on-premises.

## Flow 6 — Validate schema and data

Compare schemas, move or validate data, or use legacy comparison tools from the Tools menu after or alongside a full restore.

## Flow 7 — Transaction sync readiness

**Pre-flight only** for future on-prem-to-MI transactional replication: checks replication components, SQL Agent, network, shared folder, and table rules—no server changes yet.

## Quick map

| Goal | Where to start |
|------|----------------|
| Prove readiness | Prerequisites |
| Move DBs to Azure MI | Backup → blob → restore or Agent Workflow |
| Agentic migrate (AI) | MCP user guide + assistant |
| Watch or fix a run | AgentOps |
| Roll back MI to a time | MI PITR |
| Plan ongoing replication | Transaction CDC sync |

Runs need a Windows PC that reaches SQL Server, the backup share, Azure storage, and the Managed Instance, with correct sign-in.