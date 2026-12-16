# Author: Satish Chauhan

import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

try:
    from src.migration import mydumper_migration as migration
    from src.migration.mydumper_migration import (
        _iter_mysql_dump_statements,
        _mydumper_restore_file_groups,
        _write_defaults_file,
        MysqlEndpoint,
    )
    from src.utils import mydumper_tools as mt
except ImportError:
    from azure_migration_tool.src.migration import mydumper_migration as migration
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

    def test_mixed_dump_with_multiline_literals_comments_and_custom_delimiter(self):
        statements = [
            r"""INSERT INTO `a;b` VALUES ('x\';y', 'a'';b', "c;d")""",
            "INSERT INTO t VALUES ('first;\nsecond')",
            "/*!40000 ALTER TABLE `t` ENABLE KEYS */",
            "CREATE PROCEDURE p() BEGIN\nSELECT 'x$$y'; /* $$ */ SELECT 2;\nEND",
            "INSERT INTO t VALUES (3)",
        ]
        sql = (
            f"-- dump header;\n{statements[0]}; {statements[1]};\n{statements[2]};\n"
            f"-- routines\nDELIMITER $$\n{statements[3]}$$\nDELIMITER ;\n{statements[4]};\n"
        )
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "dump.sql"
            path.write_text(sql, encoding="utf-8", newline="\n")
            self.assertEqual(list(_iter_mysql_dump_statements(path)), statements)

    def test_batches_honor_utf8_packet_limit_and_session_boundaries(self):
        insert = "INSERT INTO t VALUES ('日本語;é')"
        pair = f"{insert};\n{insert}"
        limit = len(pair.encode("utf-8"))
        statements = [insert] * 3 + ["COMMIT", insert, "SET @x=1", insert + " " * 100 + "/* large */"]
        with mock.patch.object(migration, "_iter_mysql_dump_statements", return_value=statements):
            batches = list(migration._mysql_restore_batches(Path("dump.sql"), limit, None))
        self.assertEqual([sql for sql, _ in batches], [pair] + statements[2:])
        for sql, size in batches:
            self.assertEqual(size, len(sql.encode("utf-8")))

    def test_single_file_restore_batches_without_progress_connections(self):
        target = MysqlEndpoint("host", 3306, "who", "", "db", auth="entra_mfa")
        progress = mock.Mock()
        insert = "INSERT INTO t VALUES (1)"
        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(migration, "_pymysql_connect") as connect,
            mock.patch.object(migration, "estimate_mysql_database_bytes") as estimate,
        ):
            path = Path(td) / "dump.sql"
            path.write_text((insert + ";\n") * 100, encoding="utf-8")
            cur = connect.return_value.cursor.return_value.__enter__.return_value
            cur.fetchone.return_value = (16 * 1024 * 1024,)
            cur.nextset.side_effect = [True] * 99 + [None]
            migration.run_mysql_restore(target, path, mock.Mock(), progress_callback=progress)
            self.assertEqual(connect.call_count, 2)
            estimate.assert_not_called()
            self.assertEqual(cur.execute.call_args.args[0], ";\n".join([insert] * 100))
            self.assertEqual(cur.nextset.call_count, 100)
            size = path.stat().st_size
            self.assertEqual(progress.call_args.args[:4], ("restore", 100.0, size, size))
            self.assertEqual(progress.call_args.args[5:7], (1, 1))

    def test_partial_batch_failure_is_not_replayed_or_counted(self):
        target = MysqlEndpoint("host", 3306, "who", "", "db")
        progress = mock.Mock()
        with (
            mock.patch.object(migration, "_pymysql_connect") as connect,
            mock.patch.object(migration, "_iter_mysql_dump_statements", return_value=[
                "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)",
            ]),
        ):
            cur = connect.return_value.cursor.return_value.__enter__.return_value
            cur.fetchone.return_value = (65536,)
            cur.nextset.side_effect = ConnectionError("lost response")
            with self.assertRaises(ConnectionError):
                migration._pymysql_load_sql_file(target, Path("dump.sql"), mock.Mock(), on_stmt_bytes=progress)
            connect.assert_called_once()
            connect.return_value.close.assert_called_once()
            self.assertEqual(cur.execute.call_count, 2)
            progress.assert_not_called()

    def test_cancel_does_not_flush_pending_inserts(self):
        cancel = threading.Event()

        def inserts():
            yield "INSERT INTO t VALUES (1)"
            cancel.set()
            yield "INSERT INTO t VALUES (2)"

        with mock.patch.object(migration, "_iter_mysql_dump_statements", return_value=inserts()):
            with self.assertRaisesRegex(RuntimeError, "cancelled"):
                next(migration._mysql_restore_batches(Path("dump.sql"), 1024, cancel))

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