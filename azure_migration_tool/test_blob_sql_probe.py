import unittest

try:
    from src.backup.blob_sql_probe import headeronly_error_means_blob_readable
except ImportError:
    from azure_migration_tool.src.backup.blob_sql_probe import headeronly_error_means_blob_readable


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


if __name__ == "__main__":
    unittest.main()