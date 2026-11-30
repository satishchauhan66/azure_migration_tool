# Author: Satish Chauhan

"""Unit tests for MCP agent orchestration helpers."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from azure_migration_tool.src.orchestration.mcp_agent import (
    discover_sql_sources,
    validate_prepared_job,
)
from azure_migration_tool.src.orchestration.profile_pairing import apply_blob_mi_pairing


class TestValidatePreparedJob(unittest.TestCase):
    def test_restore_requires_entra_user(self) -> None:
        job = {
            "steps": {"backup": False, "upload": False, "restore": True},
            "backup_runs": [{"database": "Db1", "files": ["x.bak"], "run_id": "1"}],
            "restore_target": {
                "server": "mi.database.windows.net",
                "auth": "entra_mfa",
                "user": "",
            },
            "blob": {
                "storage_account_url": "https://acct.blob.core.windows.net",
                "auth_mode": "managed_identity",
                "container": "sqlbackups",
            },
        }
        report = validate_prepared_job(job)
        self.assertFalse(report["valid"])
        self.assertTrue(any("restore_target.user" in x for x in report["issues"]))


class TestDiscoverSqlSources(unittest.TestCase):
    def test_discovers_from_stripes_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Path(tmp) / "local_backup_settings.json"
            settings.write_text(
                json.dumps(
                    {
                        "stripes_by_database": {
                            "SQL01|Demo_App_PreProd": {"mode": "auto"},
                        }
                    }
                ),
                encoding="utf-8",
            )
            with mock.patch(
                "azure_migration_tool.src.orchestration.mcp_agent._settings_dir",
                return_value=Path(tmp),
            ):
                out = discover_sql_sources(include_history=False)
        self.assertEqual(out["count"], 1)
        self.assertEqual(out["servers"][0]["server"], "SQL01")
        self.assertIn("Demo_App_PreProd", out["servers"][0]["demo_candidates"])


class TestBlobMiPairing(unittest.TestCase):
    def test_applies_qa_storage_pairing(self) -> None:
        job = {
            "blob": {
                "storage_account_url": "https://pgsdbbackupeus2q.blob.core.windows.net/sqlbackups"
            },
            "restore_target": {
                "server": "route66-uat-eus2-sqlmi-03.57f0abd6c147.database.windows.net"
            },
        }
        with unittest.mock.patch(
            "azure_migration_tool.src.orchestration.profile_pairing.load_blob_mi_pairings",
            return_value={
                "pgsdbbackupeus2q.blob.core.windows.net": (
                    "route66-qa-eus2-sqlmi-02.28065f71d854.database.windows.net"
                )
            },
        ):
            out, notes = apply_blob_mi_pairing(job)
        self.assertIn("route66-qa-eus2-sqlmi-02", out["restore_target"]["server"].lower())
        self.assertTrue(notes)


if __name__ == "__main__":
    unittest.main()