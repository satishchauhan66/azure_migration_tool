# Author: Satish Chauhan

"""Smoke tests for agent run tree + validation flags (no database)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path


def test_agent_run_tree_layout() -> None:
    from azure_migration_tool.src.orchestration.agent_run_tree import (
        agent_run_tree_root,
        ensure_agent_run_tree,
        make_tree_logging_log,
        write_run_tree_manifest,
    )

    with tempfile.TemporaryDirectory() as tmp:
        job = {"job_id": "job-smoke-001", "output": {"project_path": tmp}}
        root = ensure_agent_run_tree(job)
        assert root == Path(tmp) / "worker_jobs" / "job-smoke-001"
        assert (root / "logs").is_dir()
        assert (root / "validation" / "schema").is_dir()

        lines: list[str] = []

        def base(msg: str) -> None:
            lines.append(msg)

        log = make_tree_logging_log(base, root / "logs" / "pipeline.log")
        log("hello pipeline")
        assert lines == ["hello pipeline"]
        assert (root / "logs" / "pipeline.log").read_text(encoding="utf-8").strip() == "hello pipeline"

        manifest = write_run_tree_manifest(root, job_id="job-smoke-001", artifacts={"x": "y"})
        data = json.loads(manifest.read_text(encoding="utf-8"))
        assert data["job_id"] == "job-smoke-001"
        assert agent_run_tree_root(job) == root


def test_validation_flags_from_job() -> None:
    from azure_migration_tool.src.orchestration.agent_validation import validation_flags_from_job

    assert validation_flags_from_job({}) == (False, False)
    assert validation_flags_from_job({"steps": {"schema_validation": True}}) == (True, False)
    assert validation_flags_from_job({"validation": {"schema": True, "data": True}}) == (True, True)


if __name__ == "__main__":
    test_agent_run_tree_layout()
    test_validation_flags_from_job()
    print("OK: agent validation smoke tests passed")