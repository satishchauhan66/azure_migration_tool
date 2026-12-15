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

    def test_parse_db2_list_db_directory(self):
        from gui.utils.database_utils import _parse_db2_list_db_directory_rows

        rows = [("Database alias = FILES_DB",), ("Database alias = OTHER_DB",)]
        names = _parse_db2_list_db_directory_rows(rows, [("VALUE",)])
        self.assertEqual(names, ["FILES_DB", "OTHER_DB"])

    def test_merge_master_replaces_same_database(self):
        from src.inventory.database_users_export import merge_master_privileges

        existing = [
            {
                "Server": "ss-sld-db22q",
                "Database": "FILES_DB",
                "OBJECTSCHEMA": "USERID",
                "AUTHID": "OLD_USER",
                "PRIVILEGE": "SELECT",
                "OBJECTTYPE": "TABLE",
            },
            {
                "Server": "ss-sld-db22q",
                "Database": "OTHER_DB",
                "OBJECTSCHEMA": "dbo",
                "AUTHID": "KEEP_ME",
                "PRIVILEGE": "INSERT",
                "OBJECTTYPE": "TABLE",
            },
        ]
        new_rows = [
            {
                "Server": "ss-sld-db22q",
                "Database": "FILES_DB",
                "OBJECTSCHEMA": "USERID",
                "AUTHID": "NEW_USER",
                "PRIVILEGE": "INSERT",
                "OBJECTTYPE": "TABLE",
            }
        ]
        merged = merge_master_privileges(
            existing,
            new_rows,
            replace_targets=[("ss-sld-db22q", "FILES_DB")],
        )
        self.assertEqual(len(merged), 2)
        files_db = [r for r in merged if r["Database"] == "FILES_DB"]
        self.assertEqual(len(files_db), 1)
        self.assertEqual(files_db[0]["AUTHID"], "NEW_USER")
        self.assertTrue(any(r["Database"] == "OTHER_DB" for r in merged))

    def test_unpivot_db2_tabauth_for_master_csv(self):
        from src.inventory.database_users_export import unpivot_db2_tabauth_rows

        wide = [
            {
                "GRANTEE": "CFYG_DB2_PROD_FILEXPLR",
                "TABSCHEMA": "USERID",
                "TABNAME": "FILES",
                "INSERTAUTH": "G",
                "SELECTAUTH": "",
                "UPDATEAUTH": "Y",
                "DELETEAUTH": "",
                "CONTROLAUTH": "",
                "ALTERAUTH": "",
                "INDEXAUTH": "",
                "REFAUTH": "",
                "TABLE_TYPE": "T",
            }
        ]
        rows = unpivot_db2_tabauth_rows(
            wide, server="ss-sld-db22q", database="FILES_DB"
        )
        self.assertEqual(len(rows), 2)
        insert_row = next(r for r in rows if r["PRIVILEGE"] == "INSERT")
        self.assertEqual(insert_row["Server"], "ss-sld-db22q")
        self.assertEqual(insert_row["Database"], "FILES_DB")
        self.assertEqual(insert_row["AUTHID"], "CFYG_DB2_PROD_FILEXPLR")
        self.assertEqual(insert_row["OBJECTSCHEMA"], "USERID")
        self.assertEqual(insert_row["OBJECTTYPE"], "TABLE")

    def test_build_schema_inventory_rows(self):
        from src.inventory.database_users_export import build_schema_inventory_rows

        rows = build_schema_inventory_rows(
            server="ss-sld-db22q",
            database="FILES_DB",
            schema_names=["USERID", "SYSIBM"],
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["OBJECTSCHEMA"], "USERID")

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