# Author: Satish Chauhan

"""Post-restore schema + data validation for agent/MCP pipelines (SQL Server → Azure MI)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from .agent_run_tree import append_tree_log, merge_manifest_artifacts

LogFn = Callable[[str], None]
ProgressFn = Callable[[str, str, str, str], None]


def validation_flags_from_job(job: Dict[str, Any]) -> Tuple[bool, bool]:
    """Return (schema_validation, data_validation) enabled for this job."""
    steps = job.get("steps") or {}
    vblock = job.get("validation") if isinstance(job.get("validation"), dict) else {}
    schema = bool(steps.get("schema_validation", vblock.get("schema", False)))
    data = bool(steps.get("data_validation", vblock.get("data", False)))
    if vblock.get("run_after_restore") is False and not steps:
        return schema, data
    return schema, data


def _db_pair_from_job(job: Dict[str, Any], database: str) -> Tuple[str, str]:
    src = (database or "").strip()
    try:
        from .bulk_local_blob_pipeline import resolve_restore_database_name
    except ImportError:
        from azure_migration_tool.src.orchestration.bulk_local_blob_pipeline import (
            resolve_restore_database_name,
        )
    dest = resolve_restore_database_name(
        src,
        job=job,
        target=job.get("restore_target") if isinstance(job.get("restore_target"), dict) else {},
    )
    return src, dest or src


def _connect_side(side: Dict[str, Any], server: str, database: str):
    try:
        from gui.utils.database_utils import connect_to_any_database
    except ImportError:
        from azure_migration_tool.gui.utils.database_utils import connect_to_any_database

    auth = (side.get("auth") or "windows").strip()
    return connect_to_any_database(
        server=(side.get("server") or server).strip(),
        database=database,
        auth=auth,
        user=(side.get("user") or "").strip(),
        password=side.get("password"),
        db_type=(side.get("db_type") or "sqlserver").strip(),
        port=int(side.get("port") or 1433),
        timeout=int(side.get("timeout") or 60),
    )


def _partition_row_count(cur, schema: str, name: str) -> int:
    cur.execute(
        """
        SELECT SUM(p.rows)
        FROM sys.partitions p
        JOIN sys.tables t ON p.object_id = t.object_id
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
        """,
        (schema, name),
    )
    row = cur.fetchone()
    return int(row[0] or 0) if row else 0


def _common_user_tables(cur) -> List[Tuple[str, str]]:
    try:
        from src.backup.exporters import fetch_tables
    except ImportError:
        from azure_migration_tool.src.backup.exporters import fetch_tables
    return [(r[0], r[1]) for r in fetch_tables(cur)]


def run_agent_schema_validation(
    job: Dict[str, Any],
    *,
    source_database: str,
    dest_database: str = "",
    tree_root: Path,
    log: LogFn,
    progress: Optional[ProgressFn] = None,
) -> Dict[str, Any]:
    """Compare source vs target catalogs; write report under tree_root/validation/schema/."""
    src_db, tgt_db = _db_pair_from_job(job, source_database)
    if dest_database:
        tgt_db = dest_database.strip()

    out_dir = tree_root / "validation" / "schema"
    out_dir.mkdir(parents=True, exist_ok=True)
    run_log = out_dir / "run.log"
    report_path = out_dir / "report.json"
    summary_path = out_dir / "summary.txt"

    source = job.get("source") or {}
    tgt = job.get("restore_target") or {}
    src_server = (source.get("server") or "").strip()
    tgt_server = (tgt.get("server") or "").strip()
    dest_is_azure = bool(tgt.get("target_managed_instance", True))

    def vlog(msg: str) -> None:
        log(msg)
        append_tree_log(run_log, msg)

    if progress:
        progress(src_db, "schema_validation", "running", "Connecting")

    try:
        src_conn = _connect_side(source, src_server, src_db)
        tgt_conn = _connect_side(tgt, tgt_server, tgt_db)
    except Exception as exc:
        vlog(f"[schema] connection failed: {exc}")
        if progress:
            progress(src_db, "schema_validation", "failed", str(exc))
        return {
            "status": "failed",
            "errors": [str(exc)],
            "report_path": "",
            "summary_path": "",
        }

    try:
        try:
            from src.compare.schema_compare import compare_live_databases, summarize_diff_report
        except ImportError:
            from azure_migration_tool.src.compare.schema_compare import (
                compare_live_databases,
                summarize_diff_report,
            )

        vlog(f"[schema] comparing {src_server}/{src_db} → {tgt_server}/{tgt_db}")
        if progress:
            progress(src_db, "schema_validation", "running", "Comparing catalogs")

        with src_conn.cursor() as src_cur, tgt_conn.cursor() as tgt_cur:
            report = compare_live_databases(
                src_cur,
                tgt_cur,
                source_label=f"{src_server}/{src_db}",
                target_label=f"{tgt_server}/{tgt_db}",
                dest_is_azure=dest_is_azure,
            )

        summary = summarize_diff_report(report)
        issues = (
            int(summary.get("missing", 0))
            + int(summary.get("extra", 0))
            + int(summary.get("different", 0))
        )
        status = "success" if issues == 0 else "failed"

        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        summary_path.write_text(
            "\n".join(
                [
                    f"status={status}",
                    f"issues={issues}",
                    summary.get("text") or "",
                ]
            ),
            encoding="utf-8",
        )
        merge_manifest_artifacts(
            tree_root,
            {
                "schema_report": str(report_path),
                "schema_summary": str(summary_path),
            },
        )
        vlog(f"[schema] {summary.get('text') or 'done'} → {report_path}")
        if progress:
            progress(
                src_db,
                "schema_validation",
                status,
                summary.get("text") or "",
            )
        return {
            "status": status,
            "issues": issues,
            "summary": summary,
            "report_path": str(report_path),
            "summary_path": str(summary_path),
            "errors": [] if status == "success" else [summary.get("text") or "schema mismatch"],
        }
    except Exception as exc:
        vlog(f"[schema] failed: {exc}")
        if progress:
            progress(src_db, "schema_validation", "failed", str(exc))
        return {"status": "failed", "errors": [str(exc)], "report_path": "", "summary_path": ""}
    finally:
        try:
            src_conn.close()
        except Exception:
            pass
        try:
            tgt_conn.close()
        except Exception:
            pass


def run_agent_data_validation(
    job: Dict[str, Any],
    *,
    source_database: str,
    dest_database: str = "",
    tree_root: Path,
    log: LogFn,
    progress: Optional[ProgressFn] = None,
    max_tables: int = 500,
) -> Dict[str, Any]:
    """Row-count compare for user tables; artifacts under tree_root/validation/data/."""
    src_db, tgt_db = _db_pair_from_job(job, source_database)
    if dest_database:
        tgt_db = dest_database.strip()

    out_dir = tree_root / "validation" / "data"
    out_dir.mkdir(parents=True, exist_ok=True)
    run_log = out_dir / "run.log"
    json_path = out_dir / "row_counts.json"
    csv_path = out_dir / "row_counts.csv"

    source = job.get("source") or {}
    tgt = job.get("restore_target") or {}
    src_server = (source.get("server") or "").strip()
    tgt_server = (tgt.get("server") or "").strip()

    def vlog(msg: str) -> None:
        log(msg)
        append_tree_log(run_log, msg)

    if progress:
        progress(src_db, "data_validation", "running", "Connecting")

    try:
        src_conn = _connect_side(source, src_server, src_db)
        tgt_conn = _connect_side(tgt, tgt_server, tgt_db)
    except Exception as exc:
        vlog(f"[data] connection failed: {exc}")
        if progress:
            progress(src_db, "data_validation", "failed", str(exc))
        return {"status": "failed", "errors": [str(exc)], "row_counts_path": ""}

    rows_out: List[Dict[str, Any]] = []
    mismatches = 0
    try:
        with src_conn.cursor() as src_cur, tgt_conn.cursor() as tgt_cur:
            src_tables = set(_common_user_tables(src_cur))
            tgt_tables = set(_common_user_tables(tgt_cur))
            common = sorted(src_tables & tgt_tables)[: max(1, max_tables)]
            vlog(f"[data] comparing row counts for {len(common)} table(s)")
            if progress:
                progress(src_db, "data_validation", "running", f"0/{len(common)} tables")

            for i, (schema, name) in enumerate(common, start=1):
                src_n = _partition_row_count(src_cur, schema, name)
                tgt_n = _partition_row_count(tgt_cur, schema, name)
                match = src_n == tgt_n
                if not match:
                    mismatches += 1
                rows_out.append(
                    {
                        "schema": schema,
                        "table": name,
                        "source_rows": src_n,
                        "dest_rows": tgt_n,
                        "match": match,
                    }
                )
                if progress and i % 10 == 0:
                    progress(
                        src_db,
                        "data_validation",
                        "running",
                        f"{i}/{len(common)} tables",
                    )

        status = "success" if mismatches == 0 else "failed"
        payload = {
            "status": status,
            "database": src_db,
            "dest_database": tgt_db,
            "table_count": len(rows_out),
            "mismatch_count": mismatches,
            "rows": rows_out,
        }
        json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(
                f,
                fieldnames=["schema", "table", "source_rows", "dest_rows", "match"],
            )
            w.writeheader()
            w.writerows(rows_out)

        merge_manifest_artifacts(
            tree_root,
            {
                "data_row_counts_json": str(json_path),
                "data_row_counts_csv": str(csv_path),
            },
        )
        vlog(
            f"[data] {len(rows_out)} tables, {mismatches} mismatch(es) → {json_path}"
        )
        if progress:
            progress(
                src_db,
                "data_validation",
                status,
                f"{mismatches} mismatch(es) in {len(rows_out)} tables",
            )
        return {
            "status": status,
            "mismatch_count": mismatches,
            "table_count": len(rows_out),
            "row_counts_path": str(json_path),
            "row_counts_csv": str(csv_path),
            "errors": [] if status == "success" else [f"{mismatches} table row-count mismatch(es)"],
        }
    except Exception as exc:
        vlog(f"[data] failed: {exc}")
        if progress:
            progress(src_db, "data_validation", "failed", str(exc))
        return {"status": "failed", "errors": [str(exc)], "row_counts_path": ""}
    finally:
        try:
            src_conn.close()
        except Exception:
            pass
        try:
            tgt_conn.close()
        except Exception:
            pass


def run_post_migration_validations(
    job: Dict[str, Any],
    result: Dict[str, Any],
    *,
    tree_root: Path,
    log: LogFn,
    progress: Optional[ProgressFn] = None,
) -> Dict[str, Any]:
    """
    Run enabled schema/data checks for each database in the job after restore.
    Updates ``result['steps']`` in place when validations run.
    """
    do_schema, do_data = validation_flags_from_job(job)
    if not do_schema and not do_data:
        return {"skipped": True}

    steps_cfg = job.get("steps") or {}
    restore_requested = bool(steps_cfg.get("restore", not job.get("skip_restore", False)))
    restore_ok = (result.get("steps") or {}).get("restore", {})
    restore_status = (restore_ok.get("status") or "").lower() if isinstance(restore_ok, dict) else ""
    if restore_requested:
        if not restore_status:
            log("[validation] skipped — restore step did not run")
            if progress:
                for name, enabled in (
                    ("schema_validation", do_schema),
                    ("data_validation", do_data),
                ):
                    if enabled:
                        progress("", name, "skipped", "restore did not run")
            return {"skipped": True, "reason": "restore_not_run"}
        if restore_status not in ("success", "partial"):
            log("[validation] skipped — restore did not succeed")
            if progress:
                for name, enabled in (
                    ("schema_validation", do_schema),
                    ("data_validation", do_data),
                ):
                    if enabled:
                        progress("", name, "skipped", f"restore:{restore_status}")
            return {"skipped": True, "reason": "restore_not_success"}

    source = job.get("source") or {}
    databases = [str(d).strip() for d in (source.get("databases") or []) if str(d).strip()]
    if not databases:
        databases = [
            (r.get("database") or "").strip()
            for r in (result.get("backup_runs") or [])
            if isinstance(r, dict) and (r.get("database") or "").strip()
        ]

    out: Dict[str, Any] = {"databases": {}}
    steps = result.setdefault("steps", {})

    for db in databases:
        db_out: Dict[str, Any] = {}
        if do_schema:
            db_out["schema"] = run_agent_schema_validation(
                job,
                source_database=db,
                tree_root=tree_root,
                log=log,
                progress=progress,
            )
            steps["schema_validation"] = db_out["schema"]
        if do_data:
            db_out["data"] = run_agent_data_validation(
                job,
                source_database=db,
                tree_root=tree_root,
                log=log,
                progress=progress,
            )
            steps["data_validation"] = db_out["data"]
        out["databases"][db] = db_out

    failed = False
    for dbrow in out["databases"].values():
        for block in dbrow.values():
            if isinstance(block, dict) and (block.get("status") or "").lower() == "failed":
                failed = True
                for err in block.get("errors") or []:
                    result.setdefault("errors", []).append(str(err))

    if failed and result.get("status") == "success":
        result["status"] = "completed_with_errors"
    out["status"] = "failed" if failed else "success"
    result["validation_tree"] = str(tree_root)
    return out


def run_validation_from_result_path(
    result_path: str,
    *,
    schema: bool = True,
    data: bool = True,
    job_path: str = "",
    log: Optional[LogFn] = None,
) -> Dict[str, Any]:
    """MCP/GUI helper: load result (+ optional effective job) and run validations."""
    log = log or (lambda _m: None)
    rp = Path(result_path).expanduser().resolve()
    if not rp.is_file():
        raise FileNotFoundError(str(rp))

    result = json.loads(rp.read_text(encoding="utf-8"))
    job: Dict[str, Any] = {}
    if job_path:
        jp = Path(job_path).expanduser().resolve()
        if jp.is_file():
            job = json.loads(jp.read_text(encoding="utf-8"))
    eff = rp.parent / f"{(result.get('job_id') or rp.stem.replace('_result', ''))}_job.effective.json"
    if not job and eff.is_file():
        job = json.loads(eff.read_text(encoding="utf-8"))

    if not job:
        raise ValueError("Job document required (job_path or *_job.effective.json next to result).")

    job = dict(job)
    steps = dict(job.get("steps") or {})
    if schema:
        steps["schema_validation"] = True
    if data:
        steps["data_validation"] = True
    job["steps"] = steps

    try:
        from .agent_run_tree import ensure_agent_run_tree, write_run_tree_manifest
    except ImportError:
        from azure_migration_tool.src.orchestration.agent_run_tree import (
            ensure_agent_run_tree,
            write_run_tree_manifest,
        )

    tree = ensure_agent_run_tree(job)
    write_run_tree_manifest(tree, job_id=(job.get("job_id") or ""))

    out = run_post_migration_validations(
        job, result, tree_root=tree, log=log, progress=None
    )
    rp.write_text(json.dumps(result, indent=2), encoding="utf-8")
    out["result_path"] = str(rp)
    out["run_tree_path"] = str(tree)
    return out