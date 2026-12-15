# Author: Satish Chauhan

"""Per-job folder tree for agent/MCP runs (pipeline + validation logs)."""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

_tree_lock = threading.Lock()


def _project_path_from_job(job: Dict[str, Any]) -> str:
    output = job.get("output") or {}
    return (
        (output.get("project_path") or job.get("project_path") or "").strip()
        or (os.environ.get("AMT_DEFAULT_PROJECT_PATH") or "").strip()
    )


def agent_run_tree_root(job: Dict[str, Any]) -> Path:
    """
    Layout under project::

        worker_jobs/{job_id}/
          logs/pipeline.log
          validation/schema/
          validation/data/
          manifest.json
    """
    job_id = (job.get("job_id") or "unknown").strip() or "unknown"
    project = _project_path_from_job(job)
    if project:
        return Path(project) / "worker_jobs" / job_id
    base = os.environ.get("APPDATA") or os.path.expanduser("~")
    return Path(base) / "AzureMigrationTool" / "agent_runs" / job_id


def ensure_agent_run_tree(job: Dict[str, Any]) -> Path:
    root = agent_run_tree_root(job)
    for sub in (
        "logs",
        "validation/schema",
        "validation/data",
    ):
        (root / sub).mkdir(parents=True, exist_ok=True)
    return root


def append_tree_log(path: Path, message: str) -> None:
    line = (message or "").rstrip("\n")
    if not line:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with _tree_lock:
        with path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


def make_tree_logging_log(base_log, pipeline_log_path: Path):
    """Wrap a log callback so each line is also appended to pipeline.log."""

    def combined(msg: str) -> None:
        base_log(msg)
        append_tree_log(pipeline_log_path, str(msg))

    return combined


def write_run_tree_manifest(
    root: Path,
    *,
    job_id: str,
    artifacts: Optional[Dict[str, str]] = None,
) -> Path:
    manifest_path = root / "manifest.json"
    payload: Dict[str, Any] = {
        "job_id": job_id,
        "run_tree_root": str(root),
        "updated_utc": datetime.now(timezone.utc).isoformat(),
        "paths": {
            "pipeline_log": str(root / "logs" / "pipeline.log"),
            "schema_dir": str(root / "validation" / "schema"),
            "data_dir": str(root / "validation" / "data"),
        },
        "artifacts": dict(artifacts or {}),
    }
    manifest_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return manifest_path


def merge_manifest_artifacts(root: Path, updates: Dict[str, str]) -> None:
    manifest_path = root / "manifest.json"
    data: Dict[str, Any] = {}
    if manifest_path.is_file():
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            data = {}
    arts = data.get("artifacts") if isinstance(data.get("artifacts"), dict) else {}
    arts.update({k: v for k, v in updates.items() if v})
    data["artifacts"] = arts
    data["updated_utc"] = datetime.now(timezone.utc).isoformat()
    manifest_path.write_text(json.dumps(data, indent=2), encoding="utf-8")