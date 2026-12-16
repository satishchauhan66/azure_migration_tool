"""Offline regression tests for the MySQL logical migration window and sign-in."""

import threading
import tkinter as tk
import unittest
from unittest.mock import Mock, patch

import azure_token_cache as tokens
from gui.tabs import mydumper_tab as ui
from gui.utils import azure_mysql_entra_discovery as discovery
from gui.utils import mysql_connection as mysql
from gui.widgets import connection_widget as widgets
from src.migration import mydumper_migration as migration


HOST = "example.mysql.database.azure.com"
EMAIL = "alice@example.com"


class TestMySQLSignIn(unittest.TestCase):
    def test_browser_fallback_reuses_the_work_account_without_cli(self):
        with (
            patch.object(tokens, "_mysql_browser_credentials", {}),
            patch.object(tokens, "get_aad_token_via_broker", return_value=None),
            patch("azure.identity.InteractiveBrowserCredential") as browser,
        ):
            browser.return_value.get_token.return_value.token = "test-token"
            self.assertEqual(tokens.get_mysql_aad_access_token("entra_mfa", EMAIL), "test-token")
            tokens.get_mysql_mfa_token("https://management.azure.com/.default", EMAIL)
            browser.assert_called_once()
            self.assertEqual(browser.call_args.kwargs["login_hint"], EMAIL)

    def test_network_errors_do_not_trigger_group_discovery(self):
        with (
            patch.object(tokens, "get_mysql_aad_access_token", return_value="test-token"),
            patch.object(mysql, "_connect_mysql_drivers", side_effect=TimeoutError("timeout")),
            patch.object(discovery, "list_entra_admin_logins_with_mfa") as lookup,
        ):
            with self.assertRaises(TimeoutError):
                mysql.connect_to_mysql_mariadb(HOST, auth="entra_mfa", user=EMAIL)
            lookup.assert_not_called()

    def test_direct_email_needs_no_cli_or_group_read_access(self):
        with (
            patch.object(tokens, "get_aad_token_via_broker", return_value="test-token") as broker,
            patch.object(tokens, "get_token_via_azure_cli") as cli,
            patch.object(discovery, "list_entra_admin_logins_with_mfa") as lookup,
            patch.object(mysql, "_connect_pymysql") as connect,
            patch.object(mysql, "_has_pymysql", return_value=True),
        ):
            conn = connect.return_value
            conn.cursor.return_value.fetchall.return_value = [("sales",), ("orders",)]
            names = mysql.list_mysql_databases(HOST, 3306, EMAIL, None, "entra_mfa")
            self.assertEqual(names, ["sales", "orders"])
            self.assertEqual(broker.call_args.args[:2], (tokens.MYSQL_DATABASE_SCOPE, EMAIL))
            self.assertEqual(connect.call_args.kwargs["user"], EMAIL)
            self.assertEqual(connect.call_args.kwargs["database"], "")
            self.assertTrue(connect.call_args.kwargs["use_ssl"])
            conn.close.assert_called_once()
            cli.assert_not_called()
            lookup.assert_not_called()

    def test_group_login_stays_separate_through_preflight_and_restore(self):
        ep = migration.MysqlEndpoint(HOST, 3306, EMAIL, "", "app", auth="entra_mfa")
        conn = Mock()
        conn.cursor.return_value.fetchone.return_value = ("8.0",)
        with (
            patch.object(tokens, "get_mysql_aad_access_token", return_value="test-token") as token,
            patch.object(discovery, "list_entra_admin_logins_with_mfa", return_value=["DB Team"]) as lookup,
            patch.object(mysql, "_connect_mysql_drivers", side_effect=[Exception(1045, "denied"), conn]) as driver,
        ):
            ok, message = migration.test_mysql_endpoint(ep)
            self.assertTrue(ok, message)
            self.assertEqual([c.args[3] for c in driver.call_args_list], [EMAIL, "DB Team"])
            self.assertEqual(ep.user, EMAIL)
            self.assertEqual(ep.entra_login, "DB Team")
            self.assertEqual(migration.materialize_mysql_endpoint(ep).user, "DB Team")
            lookup.assert_called_once_with(HOST, EMAIL)
            self.assertTrue(all(call.args[1] == EMAIL for call in token.call_args_list))

    def test_manual_alias_and_unrelated_admin(self):
        self.assertEqual(discovery.mysql_login_for_entra_identity(EMAIL, ["bob@example.com"]), EMAIL)
        self.assertEqual(discovery.mysql_login_for_entra_identity(EMAIL, ["A", "B"]), EMAIL)
        with (
            patch.object(tokens, "get_mysql_aad_access_token", return_value="test-token") as token,
            patch.object(mysql, "_connect_mysql_drivers") as driver,
            patch.object(discovery, "list_entra_admin_logins_with_mfa") as lookup,
        ):
            mysql.connect_to_mysql_mariadb(HOST, auth="entra_mfa", user=EMAIL, entra_login="DBA")
            self.assertEqual(driver.call_args.args[3], "DBA")
            self.assertEqual(token.call_args.args[1], EMAIL)
            lookup.assert_not_called()

    def test_arm_discovery_reads_server_administrator(self):
        with (
            patch.object(tokens, "get_mysql_mfa_token", return_value="test-token"),
            patch("requests.post") as graph,
            patch("requests.get") as arm,
        ):
            graph.return_value.json.return_value = {"data": [{"id": "/subscriptions/test/resource"}]}
            arm.return_value.json.return_value = {"value": [{"properties": {"login": "DB Team"}}]}
            self.assertEqual(discovery.list_entra_admin_logins_with_mfa(HOST, EMAIL), ["DB Team"])
            self.assertIn("name =~ 'example'", graph.call_args.kwargs["json"]["query"])
            self.assertIn("/resource/administrators?", arm.call_args.args[0])


class TestMySQLWindow(unittest.TestCase):
    def setUp(self):
        try:
            self.root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(str(exc))
        self.root.withdraw()
        self.addCleanup(self.root.destroy)
        self.window = tk.Toplevel(self.root)
        self.window.withdraw()
        self.errors = []
        self.root.report_callback_exception = lambda typ, err, tb: self.errors.append(err)
        self.dialogs = self.enterContext(patch.object(ui, "messagebox"))
        self.enterContext(patch.object(widgets, "messagebox", self.dialogs))
        self.enterContext(patch.object(widgets, "input_history_mod", None))
        self.enterContext(patch.object(widgets, "get_server_display_names", return_value=[]))
        self.enterContext(patch.object(widgets, "load_saved_servers", return_value=[]))
        self.enterContext(patch("gui.utils.server_config.load_saved_servers", return_value=[]))
        self.enterContext(patch.object(ui.MydumperTab, "_refresh_tool_status"))
        self.tab = ui.MydumperTab(self.window, Mock())
        self.tab.frame.pack(fill="both", expand=True)
        self.tab.src_server_var.set("source")
        self.tab.src_user_var.set("migrator")
        self.tab.src_password_var.set(" test ")
        self.tab.dest_server_var.set(HOST)
        self.tab.dest_user_var.set(EMAIL)
        self.root.update_idletasks()

    def wait_for(self, done):
        def check():
            if self.errors or done():
                self.root.quit()
            else:
                self.root.after(15, check)
        timeout = self.root.after(4000, self.root.quit)
        self.root.after(15, check)
        self.root.mainloop()
        self.root.after_cancel(timeout)
        self.assertEqual(self.errors, [])
        self.assertTrue(done())

    def test_refresh_then_pick_middle_row_without_another_refresh(self):
        tab = self.tab
        widget = tab.source_widget
        with patch.object(mysql, "list_mysql_databases", return_value=["a", "b", "c"]) as fetch:
            widget._ref_db_btn.invoke()
            self.assertEqual(tab.dest_db_var.get(), "")
            self.wait_for(lambda: not widget._mysql_loading)
            self.assertEqual(fetch.call_args.kwargs["password"], " test ")
            combo = widget.db_combo
            combo.tk.call(combo.cget("postcommand"))
            combo.current(1)
            combo.event_generate("<<ComboboxSelected>>")
            self.assertEqual(tab._source_endpoint().database, "b")
            self.assertEqual(tab._target_endpoint().database, "b")
            combo.event_generate("<MouseWheel>", delta=-120)
            self.assertEqual(tab.src_db_var.get(), "b")
            fetch.assert_called_once()
            tab.src_db_var.set("new_name")
            self.assertEqual(tab.dest_db_var.get(), "new_name")
            tab.dest_db_var.set("custom")
            tab.src_db_var.set("other")
            self.assertEqual(tab.dest_db_var.get(), "custom")

    def test_mfa_destination_lists_on_worker_and_preserves_email(self):
        tab = self.tab
        widget = tab.target_widget
        def fetch(**kwargs):
            self.assertIsNot(threading.current_thread(), threading.main_thread())
            self.assertEqual(kwargs["user"], EMAIL)
            kwargs["on_login"]("DB Team")
            return ["d1", "d2"]

        with patch.object(mysql, "list_mysql_databases", side_effect=fetch):
            widget._mysql_az_signin_btn.invoke()
            self.wait_for(lambda: not widget._mysql_loading)
        self.assertEqual(widget.db_combo["values"], ("d1", "d2"))
        self.assertEqual(tab._target_endpoint().user, EMAIL)
        self.assertEqual(tab._target_endpoint().entra_login, "DB Team")
        tab.dest_server_var.set("other.mysql.database.azure.com")
        self.assertFalse(widget.db_combo["values"])
        self.assertEqual(tab._target_endpoint().entra_login, "")

    def test_first_open_renders_async_results_in_native_dropdown(self):
        self.window.geometry("980x680+30000+30000")
        self.window.deiconify()
        self.root.update()
        widget = self.tab.target_widget
        combo = widget.db_combo
        with patch.object(mysql, "list_mysql_databases", return_value=["one", "two", "three"]) as fetch:
            combo.tk.call("ttk::combobox::Post", combo)
            self.wait_for(lambda: not widget._mysql_loading)
            popup = combo.tk.call("ttk::combobox::PopdownWindow", combo)
            rows = f"{popup}.f.l"
            self.assertEqual(combo.tk.call(rows, "get", 0, "end"), ("one", "two", "three"))
            combo.tk.call(rows, "selection", "clear", 0, "end")
            combo.tk.call(rows, "selection", "set", 1)
            combo.tk.call("ttk::combobox::LBSelected", rows)
            self.root.update()
            self.assertEqual(self.tab.dest_db_var.get(), "two")
            fetch.assert_called_once()

    def test_saved_profiles_retain_explicit_database_and_login(self):
        self.tab._fill_endpoint_vars(
            {"server": HOST, "port": 3306, "database": "a", "auth": "entra_mfa",
             "user": EMAIL, "entra_login": "DBA", "db_type": "mysql"}, source=False,
        )
        self.tab.src_db_var.set("b")
        self.assertEqual(self.tab.dest_db_var.get(), "a")
        self.assertEqual(self.tab._target_endpoint().entra_login, "DBA")
        self.tab.dest_auth_var.set("sql")
        self.tab.dest_server_var.set(HOST)
        self.assertEqual(self.tab._target_endpoint().auth, "sql")
        self.assertEqual(self.tab._target_endpoint().entra_login, "")

    def test_preflight_error_is_visible_even_with_hidden_log(self):
        self.tab.src_db_var.set("orders")
        self.dialogs.askyesno.return_value = True
        with (
            patch.object(ui, "migration_engine_ready", return_value=True),
            patch.object(ui, "preflight", return_value=(False, ["Target: FAIL — no access"])),
            patch.object(ui, "run_full_migration") as migrate,
        ):
            self.tab._run_full()
            self.wait_for(lambda: not self.tab._busy)
            migrate.assert_not_called()
        self.assertIn("Target: FAIL", self.dialogs.showerror.call_args.args[1])
        self.assertIs(self.dialogs.showerror.call_args.kwargs["parent"], self.window)
        self.assertIn("no access", self.tab.log_text.get("1.0", "end"))

    def test_stale_refresh_is_ignored_and_errors_belong_to_child(self):
        widget = self.tab.source_widget
        widget.db_var.set("chosen")
        with patch.object(mysql, "list_mysql_databases", return_value=["stale"]):
            widget._refresh_databases()
            widget.server_var.set("different")
            self.wait_for(lambda: not widget._mysql_loading)
        self.assertFalse(widget.db_combo["values"])
        with patch.object(mysql, "list_mysql_databases", side_effect=RuntimeError("connection failed")):
            widget._refresh_databases()
            self.wait_for(lambda: not widget._mysql_loading)
        self.assertEqual(widget.db_var.get(), "chosen")
        self.assertIs(self.dialogs.showerror.call_args.kwargs["parent"], self.window)
        self.dialogs.reset_mock()
        self.tab._run_in_thread(Mock(side_effect=RuntimeError("preflight failed")))
        self.wait_for(lambda: not self.tab._busy)
        self.dialogs.showerror.assert_called_once_with("Migration", "preflight failed", parent=self.window)


if __name__ == "__main__":
    unittest.main()
