# Author: Satish Chauhan

import unittest
from pathlib import Path
from unittest import mock

try:
    from src.migration.mydumper_migration import _write_defaults_file, MysqlEndpoint
    from src.utils import mydumper_tools as mt
except ImportError:
    from azure_migration_tool.src.migration.mydumper_migration import _write_defaults_file, MysqlEndpoint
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


if __name__ == "__main__":
    unittest.main()