import unittest
from unittest.mock import MagicMock, patch

import pyodbc

try:
    from src.backup.blob_sql_probe import headeronly_error_means_blob_readable
    from src.backup import local_backup_and_upload as upload
    from src.migration import prerequisites_check as checks
    from src.orchestration.job_spreadsheet import prerequisite_row_to_job
    from src.restore import restore_from_blob as restore
    from src.utils import database
except ImportError:
    from azure_migration_tool.src.backup.blob_sql_probe import headeronly_error_means_blob_readable
    from azure_migration_tool.src.backup import local_backup_and_upload as upload
    from azure_migration_tool.src.migration import prerequisites_check as checks
    from azure_migration_tool.src.orchestration.job_spreadsheet import prerequisite_row_to_job
    from azure_migration_tool.src.restore import restore_from_blob as restore
    from azure_migration_tool.src.utils import database


MEDIA_ERROR = (
    "[42000] [Microsoft][SQL Server]The media family on device is incorrectly formed. "
    "(3241) (SQLExecDirectW); RESTORE HEADERONLY is terminating abnormally. (3013)"
)


class TestBlobSqlProbe(unittest.TestCase):
    def test_invalid_backup_means_readable(self):
        self.assertTrue(
            headeronly_error_means_blob_readable(
                "RESTORE HEADERONLY is terminating abnormally. "
                "Error: 3241 The media family on device is incorrectly formed."
            )
        )

    def test_auth_error_not_readable(self):
        self.assertFalse(
            headeronly_error_means_blob_readable(
                "Cannot open backup device. Operating system error 5(Access is denied.)"
            )
        )

    def test_missing_blob_not_readable(self):
        self.assertFalse(
            headeronly_error_means_blob_readable(
                "Cannot open backup device. Operating system error 2(The system cannot find the file specified.)"
            )
        )

    def test_generic_and_mixed_failures_are_not_evidence_of_access(self):
        for reason in (
            "RESTORE HEADERONLY is terminating abnormally. (3013)",
            "Missing media family (3132)",
            "Cannot open backup device (3201). " + MEDIA_ERROR,
            "Timeout expired (HYT00). " + MEDIA_ERROR,
            "Forbidden 403. " + MEDIA_ERROR,
            "(3271) " + MEDIA_ERROR,
        ):
            with self.subTest(reason=reason):
                self.assertFalse(headeronly_error_means_blob_readable(reason))


class TestMigrationPreflight(unittest.TestCase):
    def setUp(self):
        self.row = dict(
            src_server="source", src_db="Example", dest_server="target", dest_db="Migrated",
            blob_auth_mode="connection_string", blob_connection_string="mock",
            blob_container="backups", dest_managed_instance="false", _skip_unc_probe=True,
        )
        self.mock(checks, "test_sql_connection", (True, "ok"))
        self.mock(checks, "test_src_backup_database_permission", (True, "ok"))
        self.mock(checks, "test_dest_server", (True, "ok", [], False))
        self.mock(checks, "test_src_sql_unc_light", (True, "ok", []))
        self.service = MagicMock()
        self.mock(upload, "_get_tool_blob_service_client", self.service)
        self.blob = self.service.get_blob_client.return_value
        self.blob.upload_blob.return_value = {"etag": "probe-version"}
        self.conn = MagicMock()
        self.mock(database, "pick_sql_driver", "mock")
        self.connect = self.mock(database, "connect_to_database", self.conn)
        self.mock(restore, "_import_bak_to_blob_helpers", MagicMock())
        self.credential = self.mock(restore, "_ensure_sql_blob_credential", None)
        self.mock(restore, "_fetch_database_state_desc", "ONLINE")
        self.drop = self.mock(restore, "_drop_database_if_exists_for_confirmed_replace", (False, "stop"))
        self.prepare = self.mock(restore, "_prepare_blob_restore_urls", (None, {
            "acct_url": "https://example.blob.core.windows.net", "container": "backups",
            "credential_name": "example", "stripe_paths": ["sample.bak"],
            "restore_urls": ["https://example.blob.core.windows.net/backups/sample.bak"],
        }))
        self.cursor = self.conn.cursor.return_value
        self.cursor.nextset.return_value = False

    def mock(self, obj, attr, value):
        p = patch.object(obj, attr, return_value=value)
        self.addCleanup(p.stop)
        return p.start()

    def test_probe_is_fresh_and_deleted_after_read(self):
        self.cursor.execute.side_effect = pyodbc.Error(MEDIA_ERROR)
        paths = set()
        for _ in range(2):
            result = checks.run_row_prerequisites(self.row)
            self.assertTrue(result.passed, result.logs)
            path = self.service.get_blob_client.call_args.args[1]
            self.assertTrue(path.startswith("_amt-tool/"))
            self.assertEqual(self.prepare.call_args.kwargs["blob_path"], path)
            self.assertEqual(self.connect.call_args.kwargs["server"], "target")
            paths.add(path)
        self.assertEqual(len(paths), 2)
        self.assertFalse(self.blob.upload_blob.call_args.kwargs["overwrite"])
        self.assertEqual(self.blob.delete_blob.call_count, 2)
        self.assertEqual(self.blob.delete_blob.call_args.kwargs["etag"], "probe-version")
        self.service.get_container_client.assert_not_called()
        self.conn.close.assert_called()

    def test_unc_failure_is_advisory_in_fast_and_full_checks(self):
        self.cursor.execute.side_effect = pyodbc.Error(MEDIA_ERROR)
        for fast, probe in ((True, "test_src_sql_unc_light"), (False, "test_src_sql_unc")):
            with self.subTest(fast=fast), patch.object(checks, probe) as check_unc:
                check_unc.return_value = (False, "Share unavailable", ["Share unavailable"])
                result = checks.run_row_prerequisites(dict(self.row, _skip_unc_probe=fast))
                self.assertTrue(result.passed, result.logs)
                self.assertEqual(result.blocked_step, "")
                self.assertEqual(result.unc_status, "WARN")
                summary = "\n".join(result.summary_block_lines())
                self.assertIn("Warnings", summary)
                self.assertIn("Source UNC path: Share unavailable", summary)
                self.assertNotIn("migration blocked", summary)

    def test_unc_timeout_does_not_hide_restore_failure(self):
        checks.test_src_sql_unc_light.side_effect = TimeoutError("Share timeout")
        self.cursor.execute.side_effect = pyodbc.Error("Cannot open backup device (3201)")
        result = checks.run_row_prerequisites(self.row)
        self.assertEqual(result.unc_status, "WARN")
        self.assertEqual(result.blocked_step, "3/3 Restore")
        self.assertFalse(result.passed)

    def test_unc_warning_does_not_bypass_backup_permission(self):
        result = checks.PrerequisiteRowResult(
            "Example", True, True, True, True, src_backup_ok=False, unc_ok=False
        )
        self.assertEqual(result.unc_status, "WARN")
        self.assertEqual(result.blocked_step, "1/3 Backup")

    def test_upload_failure_skips_sql_read_and_cleanup(self):
        self.blob.upload_blob.side_effect = PermissionError("write denied")
        result = checks.run_row_prerequisites(self.row)
        self.assertFalse(result.passed)
        self.assertFalse(result.src_blob_ok)
        self.assertEqual(result.blocked_step, "2/3 Upload")
        self.assertIsNone(result.dest_blob_ok)
        self.assertIn("2/3 Upload:", "\n".join(result.summary_block_lines()))
        self.connect.assert_not_called()
        self.blob.delete_blob.assert_not_called()

    def test_destination_unreachable_after_successful_upload(self):
        self.cursor.execute.side_effect = pyodbc.Error(
            "Cannot open backup device. Operating system error 53. (3201) "
            "RESTORE HEADERONLY is terminating abnormally. (3013)"
        )
        result = checks.run_row_prerequisites(self.row)
        self.assertTrue(result.src_blob_ok)
        self.assertFalse(result.passed)
        self.assertEqual(result.blocked_step, "3/3 Restore")
        self.assertIn("3/3 Restore: destination SQL → Blob", "\n".join(result.summary_block_lines()))
        self.assertIn("3201", result.dest_blob_detail)
        self.blob.delete_blob.assert_called_once()

    def test_credential_failure_cannot_pass_as_probe_read(self):
        self.credential.side_effect = pyodbc.Error(MEDIA_ERROR)
        self.assertFalse(checks.run_row_prerequisites(self.row).passed)

    def test_timeout_identifies_active_step(self):
        def timeout(seconds, fn, row, log):
            log("Step 3/3 Restore: destination SQL → Blob")
            return None

        with patch.object(checks, "_run_with_timeout", side_effect=timeout):
            result = checks.run_row_prerequisites_bounded(self.row)
        self.assertEqual(result.blocked_step, "3/3 Restore")
        self.assertIn("destination SQL → Blob", "\n".join(result.logs))

    def test_failed_and_unchecked_rows_cannot_start(self):
        try:
            from gui.tabs import prerequisites_tool_tab as tab
        except ImportError:
            from azure_migration_tool.gui.tabs import prerequisites_tool_tab as tab
        ui = MagicMock()
        ui.tree.selection.return_value = ["a", "b"]
        ui._rows = {"a": self.row, "b": dict(self.row, src_db="Other")}
        ui._results = {"a": checks.PrerequisiteRowResult("Example", True, True, True, False)}
        with patch.object(tab, "messagebox") as dialogs:
            tab.PrerequisitesToolTab._start_migrations(ui)
        dialogs.showerror.assert_called_once()
        self.assertIn("3/3 Restore", dialogs.showerror.call_args.args[1])
        self.assertIn("Other", dialogs.showerror.call_args.args[1])
        dialogs.askyesno.assert_not_called()
        ui._build_mcp_job_for_row.assert_not_called()

    def test_job_keeps_checked_settings(self):
        job = prerequisite_row_to_job(self.row)
        self.assertEqual(job["blob"]["connection_string"], "mock")
        self.assertFalse(job["restore_target"]["target_managed_instance"])

    def replace(self, path="sample.bak"):
        return restore.run_restore_from_blob(
            "target", "Migrated", "windows", None, None,
            blob_path=path, drop_existing_confirmed=True,
        )

    def test_real_backup_read_failure_never_drops_target(self):
        for error in (MEDIA_ERROR, "SQL timeout", "Access denied (3201)"):
            with self.subTest(error=error):
                self.cursor.execute.side_effect = pyodbc.Error(error)
                result = self.replace()
                self.assertEqual(result["status"], "failed")
                self.assertIn("Restore preflight failed", result["error"])
                self.drop.assert_not_called()

    def test_incomplete_or_invalid_backup_never_drops_target(self):
        self.cursor.description = [("BackupType",), ("IsDamaged",)]
        for rows in ([], [(1, True)], [(2, False)]):
            self.cursor.fetchall.return_value = rows
            self.assertEqual(self.replace()["status"], "failed")
        self.cursor.fetchall.return_value = [(1, False)]
        self.assertEqual(self.replace("sample_part01of02.bak")["status"], "failed")
        self.cursor.nextset.side_effect = pyodbc.Error("late read error")
        self.assertEqual(self.replace()["status"], "failed")
        self.drop.assert_not_called()

    def test_valid_header_precedes_confirmed_replacement(self):
        self.cursor.description = [("BackupType",), ("IsDamaged",)]
        self.cursor.fetchall.return_value = [(1, False)]
        self.replace()
        self.assertIn("RESTORE HEADERONLY FROM URL", self.cursor.execute.call_args.args[0])
        self.drop.assert_called_once()


if __name__ == "__main__":
    unittest.main()