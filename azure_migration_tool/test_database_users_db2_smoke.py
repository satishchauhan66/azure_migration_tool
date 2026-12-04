# Author: Satish Chauhan
"""Smoke tests for DB2 user export (no live DB2 required)."""

import os
import unittest
from unittest.mock import MagicMock


class TestDatabaseUsersDb2Smoke(unittest.TestCase):
    def test_java_and_jdbc_driver_discoverable(self):
        from setup.auto_setup import DependencyChecker
        from src.utils.database import ensure_db2_jdbc_driver

        ok, _msg = DependencyChecker().check_java()
        self.assertTrue(ok, "Java 11+ must be available (installer/java or JAVA_HOME)")
        jar = ensure_db2_jdbc_driver()
        self.assertTrue(jar and os.path.isfile(jar))

    def test_extract_db2_users_from_cursor_rows(self):
        from src.inventory.database_users_export import extract_db2_users

        cur = MagicMock()
        cur.description = [
            ("User_Or_Group",),
            ("GranteeType",),
            ("Assigned_Role",),
            ("Granted_By",),
        ]
        cur.fetchall.return_value = [("APPUSER", "U", "READROLE", "DBA")]

        rows = extract_db2_users(cur, include_groups=False)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["User_Or_Group"], "APPUSER")

    def test_jaydebeapi_import_and_jvm_driver_class(self):
        import jpype
        from src.utils.database import ensure_db2_jdbc_driver, _ensure_java_for_db2_jdbc

        ok, _ = _ensure_java_for_db2_jdbc()
        self.assertTrue(ok)
        jar = ensure_db2_jdbc_driver()
        self.assertIsNotNone(jar)

        import jaydebeapi  # noqa: F401

        if not jpype.isJVMStarted():
            path_for_cp = jar.replace("\\", "/")
            jvm_path = jpype.getDefaultJVMPath()
            jpype.startJVM(jvm_path, f"-Djava.class.path={path_for_cp}")
        jpype.JClass("com.ibm.db2.jcc.DB2Driver")


if __name__ == "__main__":
    unittest.main()