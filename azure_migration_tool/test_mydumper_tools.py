# Author: Satish Chauhan

import unittest
from pathlib import Path
from unittest import mock

try:
    from src.migration.mydumper_migration import (
        _iter_mysql_dump_statements,
        _mydumper_restore_file_groups,
        _write_defaults_file,
        MysqlEndpoint,
    )
    from src.utils import mydumper_tools as mt
except ImportError:
    from azure_migration_tool.src.migration.mydumper_migration import (
        _iter_mysql_dump_statements,
        _mydumper_restore_file_groups,
        _write_defaults_file,
        MysqlEndpoint,
    )
    from azure_migration_tool.src.utils import mydumper_tools as mt


class TestMydumperTools(unittest.TestCase):
    def test_find_exe_in_custom_root(self):
        with mock.patch.object(mt, "get_app_base_dir", return_value=Path("C:/fake")):
            roots = mt.bundled_mydumper_search_roots()
            self.assertTrue(any("mydumper" in str(r).lower() for r in roots))

    def test_defaults_file_ssl(self, tmp_path=None):
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cnf"
            ep = MysqlEndpoint(
                host="h",
                port=3306,
                user="u",
                password="p",
                database="db",
                use_ssl=True,
            )
            _write_defaults_file(p, "mydumper", ep)
            text = p.read_text(encoding="utf-8")
            self.assertIn("[mydumper]", text)
            self.assertIn("ssl=on", text)
            self.assertIn("password=p", text)

    def test_iter_mysql_dump_honors_delimiter(self):
        import tempfile

        sql = (
            "INSERT INTO t VALUES ('a;b');\n"
            "DELIMITER ;;\n"
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET @x=1; END ;;\n"
            "DELIMITER ;\n"
            "INSERT INTO t VALUES (2);\n"
        )
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "dump.sql"
            path.write_text(sql, encoding="utf-8")
            stmts = list(_iter_mysql_dump_statements(path))
        self.assertEqual(len(stmts), 3)
        self.assertTrue(stmts[0].startswith("INSERT INTO t"))
        self.assertIn("CREATE TRIGGER", stmts[1])
        self.assertNotIn("DELIMITER", stmts[1])
        self.assertTrue(stmts[2].startswith("INSERT INTO t VALUES (2)"))

    def test_iter_mysql_dump_semicolon_inside_string(self):
        import tempfile

        sql = "INSERT INTO t VALUES ('semi;colon');\n"
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "dump.sql"
            path.write_text(sql, encoding="utf-8")
            stmts = list(_iter_mysql_dump_statements(path))
        self.assertEqual(len(stmts), 1)
        self.assertIn("semi;colon", stmts[0])

    def test_mydumper_restore_file_groups(self):
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "pgtestnet-schema-create.sql").write_text("", encoding="utf-8")
            (root / "pgtestnet.users-schema.sql").write_text("", encoding="utf-8")
            (root / "pgtestnet.users.sql").write_text("", encoding="utf-8")
            (root / "dump.sql").write_text("", encoding="utf-8")
            pre, schema, data = _mydumper_restore_file_groups(root)
        self.assertEqual(len(pre), 1)
        self.assertEqual(len(schema), 1)
        self.assertEqual(len(data), 1)


if __name__ == "__main__":
    unittest.main()