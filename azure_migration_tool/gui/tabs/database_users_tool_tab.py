# Author: Satish Chauhan
"""Tools > Database users — extract users/roles from SQL Server, Azure MI, and DB2."""

from __future__ import annotations

import os
import threading
import webbrowser
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from uuid import uuid4

import pandas as pd
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext, ttk

try:
    from gui.dialogs.database_users_row_dialog import open_database_users_row_dialog
except ImportError:
    from azure_migration_tool.gui.dialogs.database_users_row_dialog import (
        open_database_users_row_dialog,
    )

try:
    from gui.utils.excel_utils import create_sample_excel, read_bulk_config_spreadsheet
except ImportError:
    from azure_migration_tool.gui.utils.excel_utils import (
        create_sample_excel,
        read_bulk_config_spreadsheet,
    )

try:
    from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll
except ImportError:
    from azure_migration_tool.gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll

try:
    from src.inventory.database_users_export import (
        export_database_users_batch,
        resolve_export_rows_with_database_picker,
        resolve_platform,
        row_exports_all_databases,
    )
except ImportError:
    from azure_migration_tool.src.inventory.database_users_export import (
        export_database_users_batch,
        resolve_export_rows_with_database_picker,
        resolve_platform,
        row_exports_all_databases,
    )

_REQUIRED_IMPORT = ["src_server", "src_db"]
_SECRET_EXPORT_KEYS = frozenset({"src_password", "password"})


class DatabaseUsersToolTab:
    def __init__(self, parent: tk.Widget, main_window: Any) -> None:
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self._rows: Dict[str, Dict[str, Any]] = {}
        self._status: Dict[str, str] = {}
        self._running = False
        self._last_output: Optional[str] = None
        self._create_widgets()

    def set_project_path(self, _project_path: Optional[str]) -> None:
        pass

    def _create_widgets(self) -> None:
        shell = ttk.Frame(self.frame)
        shell.pack(fill=tk.BOTH, expand=True)

        hdr = ttk.Frame(shell)
        hdr.pack(fill=tk.X, padx=8, pady=(8, 6))
        tk.Label(hdr, text="Database users & roles", font=("Arial", 12, "bold")).pack(side=tk.LEFT)
        self.status_var = tk.StringVar(value="Step 1: add databases → Step 2: Export users")
        tk.Label(hdr, textvariable=self.status_var, fg="gray").pack(side=tk.RIGHT)

        steps = ttk.Frame(shell)
        steps.pack(fill=tk.X, padx=8, pady=(0, 8))
        tk.Label(
            steps,
            text="DB2: Add saved connection (e.g. ss-sld-db22q - ALL) → Export → pick databases → master.csv "
            "(Database, AUTHID, PRIVILEGE, OBJECTSCHEMA, OBJECTTYPE).",
            fg="#444",
        ).pack(anchor=tk.W)
        tk.Label(
            steps,
            text="Need many at once? Use Template → fill Excel → Import. "
            "Drivers: SQL ODBC 17+ (SQL/Azure); IBM DB2 ODBC (DB2).",
            fg="gray",
            wraplength=900,
            justify=tk.LEFT,
        ).pack(anchor=tk.W, pady=(4, 0))

        row_btn = ttk.Frame(shell)
        row_btn.pack(fill=tk.X, padx=8, pady=(0, 4))
        ttk.Button(row_btn, text="Import…", command=self._import_spreadsheet, width=10).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(row_btn, text="Template…", command=self._download_template, width=10).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(row_btn, text="Add database…", command=self._add_row_dialog, width=14).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(row_btn, text="Add saved connection…", command=self._add_saved_connection, width=18).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(row_btn, text="Edit…", command=self._edit_row_dialog, width=8).pack(side=tk.LEFT, padx=2)
        ttk.Button(row_btn, text="Select databases…", command=self._select_databases_dialog, width=16).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(row_btn, text="Remove", command=self._remove_selected, width=10).pack(side=tk.LEFT, padx=2)

        run_btn = ttk.Frame(shell)
        run_btn.pack(fill=tk.X, padx=8, pady=(0, 6))
        self.export_btn = ttk.Button(run_btn, text="Export users…", command=self._run_export, width=14)
        self.export_btn.pack(side=tk.LEFT, padx=2)
        ttk.Button(run_btn, text="Open last folder", command=self._open_last_folder, width=16).pack(
            side=tk.LEFT, padx=2
        )
        self.include_db2_groups_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            run_btn,
            text="Include DB2 groups",
            variable=self.include_db2_groups_var,
        ).pack(side=tk.LEFT, padx=(12, 0))

        scroll_host = ttk.Frame(shell)
        scroll_host.pack(fill=tk.BOTH, expand=True, padx=8, pady=(0, 4))
        table_frame = ttk.Frame(scroll_host)
        table_frame.pack(fill=tk.BOTH, expand=True)
        cols = ("label", "platform", "server", "database", "auth", "status")
        self.tree = ttk.Treeview(table_frame, columns=cols, show="headings", height=10)
        headings = {
            "label": "Name",
            "platform": "Type",
            "server": "Server / host",
            "database": "Database",
            "auth": "Sign-in",
            "status": "Status",
        }
        widths = {"label": 120, "platform": 100, "server": 200, "database": 120, "auth": 100, "status": 72}
        for c in cols:
            self.tree.heading(c, text=headings[c])
            self.tree.column(c, width=widths.get(c, 80), stretch=c in ("server", "database"))
        tree_vsb = ttk.Scrollbar(table_frame, orient=tk.VERTICAL, command=self.tree.yview)
        self.tree.configure(yscrollcommand=tree_vsb.set)
        self.tree.grid(row=0, column=0, sticky="nsew")
        tree_vsb.grid(row=0, column=1, sticky="ns")
        table_frame.rowconfigure(0, weight=1)
        table_frame.columnconfigure(0, weight=1)

        log_frame = ttk.LabelFrame(shell, text="Log", padding=4)
        log_frame.pack(fill=tk.BOTH, expand=False, padx=8, pady=(0, 8))
        self.log = scrolledtext.ScrolledText(log_frame, height=8, state=tk.DISABLED, wrap=tk.WORD)
        self.log.pack(fill=tk.BOTH, expand=True)

    def _log(self, msg: str) -> None:
        def _append() -> None:
            self.log.configure(state=tk.NORMAL)
            self.log.insert(tk.END, msg + "\n")
            self.log.see(tk.END)
            self.log.configure(state=tk.DISABLED)

        self.frame.after(0, _append)

    def _platform_label(self, row: Dict[str, Any]) -> str:
        p = resolve_platform(row)
        return {
            "sqlserver": "SQL Server",
            "azure_mi": "Azure MI",
            "db2": "DB2",
        }.get(p, p)

    def _auth_label(self, row: Dict[str, Any]) -> str:
        if resolve_platform(row) == "db2":
            return "DB2 user"
        auth = (row.get("src_auth") or "").lower()
        return {
            "windows": "Windows",
            "entra_mfa": "Entra MFA",
            "azure_cli": "Azure CLI",
            "sql": "SQL login",
        }.get(auth, auth or "—")

    def _refresh_tree_row(self, iid: str) -> None:
        row = self._rows.get(iid) or {}
        db_display = str(row.get("src_db") or "").strip()
        selected = str(row.get("selected_export_databases") or "").strip()
        if selected:
            parts = [p.strip() for p in selected.split(",") if p.strip()]
            if len(parts) == 1:
                db_display = parts[0]
            elif parts:
                db_display = f"{len(parts)} selected"
        elif not db_display and row_exports_all_databases(row):
            db_display = "(pick on export)"
        elif not db_display:
            db_display = "(pick on export)"
        label = str(row.get("row_label") or db_display or "—")
        values = (
            label,
            self._platform_label(row),
            row.get("src_server", ""),
            db_display,
            self._auth_label(row),
            self._status.get(iid, "—"),
        )
        if self.tree.exists(iid):
            self.tree.item(iid, values=values)
        else:
            self.tree.insert("", tk.END, iid=iid, values=values)

    def _merge_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        out = dict(row)
        if not out.get("platform"):
            if (out.get("src_db_type") or "").lower() == "db2":
                out["platform"] = "db2"
        if not out.get("src_auth"):
            out["src_auth"] = "windows"
        return out

    def _add_row_from_dict(self, row: Dict[str, Any]) -> str:
        merged = self._merge_row(row)
        iid = str(uuid4())
        self._rows[iid] = merged
        self._status[iid] = "—"
        self._refresh_tree_row(iid)
        return iid

    def _import_spreadsheet(self) -> None:
        path = filedialog.askopenfilename(
            title="Import database list",
            filetypes=[
                ("Spreadsheets", "*.xlsx *.csv"),
                ("Excel", "*.xlsx"),
                ("CSV", "*.csv"),
                ("All", "*.*"),
            ],
        )
        if not path:
            return
        try:
            rows = read_bulk_config_spreadsheet(path, _REQUIRED_IMPORT)
        except Exception as ex:
            messagebox.showerror("Import", str(ex))
            return
        for row in rows:
            self._add_row_from_dict(row)
        self.status_var.set(f"Imported {len(rows)} row(s).")

    def _download_template(self) -> None:
        path = create_sample_excel("database_users")
        if path:
            messagebox.showinfo("Template", f"Saved template:\n{path}")

    def _remove_selected(self) -> None:
        for iid in self.tree.selection():
            self._rows.pop(iid, None)
            self._status.pop(iid, None)
            self.tree.delete(iid)

    def _add_saved_connection(self) -> None:
        try:
            from gui.utils.server_config import get_server_config, get_server_display_names
        except ImportError:
            from azure_migration_tool.gui.utils.server_config import (
                get_server_config,
                get_server_display_names,
            )

        names = get_server_display_names()
        if not names:
            messagebox.showinfo("Saved connection", "No saved connections in the main app list.")
            return
        pick = tk.Toplevel(self.frame)
        pick.title("Saved connection")
        pick.transient(self.frame.winfo_toplevel())
        pick.grab_set()
        var = tk.StringVar()
        ttk.Label(pick, text="Pick a saved connection:", padding=8).pack(anchor=tk.W)
        combo = ttk.Combobox(pick, textvariable=var, values=names, state="readonly", width=52)
        combo.pack(padx=8, pady=(0, 8))
        if names:
            var.set(names[0])

        def _ok() -> None:
            cfg = get_server_config(var.get().strip())
            pick.destroy()
            if not cfg:
                return
            db_type = str(cfg.get("db_type") or "sqlserver").strip().lower()
            if db_type == "db2":
                row = {
                    "row_label": str(cfg.get("display_name") or cfg.get("server") or ""),
                    "platform": "db2",
                    "src_server": str(cfg.get("server") or ""),
                    "src_user": str(cfg.get("user") or ""),
                    "src_password": str(cfg.get("password") or ""),
                    "src_port": str(cfg.get("port") or "50000"),
                    "src_db": "",
                    "catalog_database": str(cfg.get("database") or ""),
                    "all_databases": "yes",
                    "src_db_type": "db2",
                    "include_db2_groups": "no",
                    "db2_ssh_first": "yes",
                    "db2_export_via_ssh": "yes",
                    "ssh_port": str(cfg.get("ssh_port") or "22"),
                    "ssh_user": str(cfg.get("ssh_user") or ""),
                    "ssh_password": str(cfg.get("ssh_password") or ""),
                    "ssh_key_path": str(cfg.get("ssh_key_path") or cfg.get("ssh_ppk_path") or ""),
                    "ssh_user": str(cfg.get("ssh_user") or cfg.get("user") or ""),
                    "ssh_password": str(cfg.get("ssh_password") or cfg.get("password") or ""),
                    "saved_connection": str(cfg.get("display_name") or ""),
                }
            else:
                row = {
                    "row_label": str(cfg.get("display_name") or cfg.get("server") or ""),
                    "platform": "azure_mi" if "database.windows.net" in str(cfg.get("server") or "").lower() else "sqlserver",
                    "src_server": str(cfg.get("server") or ""),
                    "src_auth": str(cfg.get("auth") or "entra_mfa"),
                    "src_user": str(cfg.get("user") or ""),
                    "src_password": str(cfg.get("password") or ""),
                    "src_db": "",
                    "all_databases": "yes",
                    "src_db_type": "sqlserver",
                    "include_db2_groups": "no",
                }
            self._add_row_from_dict(row)
            self.status_var.set(f"Added saved connection: {row['row_label']}")

        btn_row = ttk.Frame(pick, padding=8)
        btn_row.pack(fill=tk.X)
        ttk.Button(btn_row, text="Cancel", command=pick.destroy).pack(side=tk.RIGHT, padx=4)
        ttk.Button(btn_row, text="Add", command=_ok).pack(side=tk.RIGHT)

    def _add_row_dialog(self) -> None:
        defaults = {
            "src_server": self.main_window.shared_src_server.get(),
            "src_db": self.main_window.shared_src_db.get(),
            "src_auth": self.main_window.shared_src_auth.get() or "entra_mfa",
            "src_user": self.main_window.shared_src_user.get(),
            "platform": "sql",
        }
        data = open_database_users_row_dialog(self.frame, title="Add database", initial=defaults)
        if data:
            rows = data if isinstance(data, list) else [data]
            for row in rows:
                self._add_row_from_dict(row)
            if len(rows) > 1:
                self.status_var.set(f"Added {len(rows)} databases.")

    def _select_databases_dialog(self) -> None:
        sel = self.tree.selection()
        if not sel:
            messagebox.showinfo("Select databases", "Select a row first.")
            return
        iid = sel[0]
        row = dict(self._rows.get(iid) or {})
        if not str(row.get("src_server") or "").strip():
            messagebox.showinfo("Select databases", "This row has no server/host.")
            return

        self.status_var.set("Listing databases…")

        def run() -> None:
            err: Optional[str] = None
            names: List[str] = []
            try:
                try:
                    from src.inventory.database_users_export import (
                        discover_databases_for_inventory_row,
                        fan_out_row_to_databases,
                    )
                except ImportError:
                    from azure_migration_tool.src.inventory.database_users_export import (
                        discover_databases_for_inventory_row,
                        fan_out_row_to_databases,
                    )
                names = discover_databases_for_inventory_row(
                    row, on_log=self._log, tk_root=self.frame
                )
            except Exception as exc:
                err = str(exc)

            def show_picker() -> None:
                if err:
                    messagebox.showerror("Select databases", err)
                    self.status_var.set("Could not list databases.")
                    return
                try:
                    from gui.dialogs.database_users_db_picker_dialog import (
                        open_database_users_db_picker_dialog,
                    )
                except ImportError:
                    from azure_migration_tool.gui.dialogs.database_users_db_picker_dialog import (
                        open_database_users_db_picker_dialog,
                    )
                pre = str(row.get("selected_export_databases") or "").strip()
                pre_list = [p.strip() for p in pre.split(",") if p.strip()]
                if not pre_list and str(row.get("src_db") or "").strip():
                    pre_list = [str(row.get("src_db") or "").strip()]
                picked = open_database_users_db_picker_dialog(
                    self.frame,
                    title=f"Select databases — {row.get('row_label') or row.get('src_server')}",
                    server=str(row.get("src_server") or ""),
                    database_names=names,
                    preselected=pre_list or names,
                )
                if not picked:
                    self.status_var.set("Selection cancelled.")
                    return
                try:
                    from src.inventory.database_users_export import fan_out_row_to_databases
                except ImportError:
                    from azure_migration_tool.src.inventory.database_users_export import (
                        fan_out_row_to_databases,
                    )
                row_copy = dict(row)
                row_copy["selected_export_databases"] = ",".join(picked)
                expanded = fan_out_row_to_databases(row_copy, picked)
                if len(expanded) == 1:
                    self._rows[iid] = self._merge_row(expanded[0])
                    self._refresh_tree_row(iid)
                    self.status_var.set(f"Ready: {expanded[0].get('src_db', '')}")
                else:
                    self._rows[iid] = self._merge_row(expanded[0])
                    self._refresh_tree_row(iid)
                    for extra in expanded[1:]:
                        self._add_row_from_dict(extra)
                    self.status_var.set(f"Ready: {len(expanded)} database(s).")

            self.frame.after(0, show_picker)

        threading.Thread(target=run, daemon=True).start()

    def _edit_row_dialog(self) -> None:
        sel = self.tree.selection()
        if not sel:
            messagebox.showinfo("Edit", "Select a row first.")
            return
        iid = sel[0]
        data = open_database_users_row_dialog(
            self.frame,
            title="Edit database",
            initial=dict(self._rows.get(iid) or {}),
        )
        if data:
            row = data if isinstance(data, dict) else (data[0] if data else None)
            if not row:
                return
            self._rows[iid] = self._merge_row(row)
            self._status[iid] = "—"
            self._refresh_tree_row(iid)

    def _run_export(self) -> None:
        if self._running:
            return
        if not self._rows:
            messagebox.showinfo("Export", "Add or import at least one database row.")
            return

        sel = self.tree.selection()
        if sel:
            rows_to_run = [dict(self._rows[i]) for i in sel]
            row_ids = list(sel)
        else:
            row_ids = list(self._rows.keys())
            rows_to_run = [dict(self._rows[i]) for i in row_ids]

        default_dir = os.path.join(
            os.path.expanduser("~"),
            "Documents",
            "database_users_export",
            datetime.now().strftime("%Y%m%d_%H%M%S"),
        )
        parent_default = os.path.join(os.path.expanduser("~"), "Documents", "database_users_export")
        out_dir = filedialog.askdirectory(
            title="Choose export folder (parent; cumulative master.csv is stored here)",
            initialdir=parent_default if os.path.isdir(parent_default) else os.path.expanduser("~"),
        )
        if not out_dir:
            return
        out_path = Path(out_dir)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        export_root = out_path / f"database_users_{stamp}"

        self._running = True
        self.export_btn.configure(state=tk.DISABLED)
        for iid in row_ids:
            self._status[iid] = "Running…"
            self._refresh_tree_row(iid)
        include_groups = self.include_db2_groups_var.get()

        try:
            rows_to_run = resolve_export_rows_with_database_picker(
                self.frame,
                rows_to_run,
                on_log=self._log,
                tk_root=self.frame,
            )
        except Exception as exc:
            self._running = False
            self.export_btn.configure(state=tk.NORMAL)
            for iid in row_ids:
                self._status[iid] = "FAIL"
                self._refresh_tree_row(iid)
            messagebox.showerror("Export", str(exc))
            return
        if rows_to_run is None:
            self._running = False
            self.export_btn.configure(state=tk.NORMAL)
            for iid in row_ids:
                self._status[iid] = "—"
                self._refresh_tree_row(iid)
            self.status_var.set("Export cancelled.")
            return

        self.status_var.set(f"Exporting {len(rows_to_run)} database(s)…")

        def _worker() -> None:
            try:
                batch = export_database_users_batch(
                    rows_to_run,
                    export_root,
                    include_db2_groups=include_groups,
                    persistent_master_path=out_path / "master.csv",
                    discover_servers=False,
                    on_log=lambda m: self._log(m),
                )
                self._last_output = batch["output_root"]

                def _finish() -> None:
                    results = batch["results"]
                    ok = sum(1 for r in results if r.ok)
                    if len(row_ids) == 1 and len(results) != 1:
                        status = "OK" if ok == len(results) else ("FAIL" if ok == 0 else "PARTIAL")
                        self._status[row_ids[0]] = status
                        self._refresh_tree_row(row_ids[0])
                    else:
                        for iid, res_row in zip(row_ids, results):
                            self._status[iid] = "OK" if res_row.ok else "FAIL"
                            self._refresh_tree_row(iid)
                    self.status_var.set(
                        f"Done: {ok}/{len(results)} OK — {batch['output_root']}"
                    )
                    self._log(f"Manifest: {batch['manifest_path']}")
                    self._log(
                        f"This run master ({batch.get('master_privilege_row_count', 0)} rows): "
                        f"{batch.get('master_csv_path', '')}"
                    )
                    if batch.get("persistent_master_csv_path"):
                        self._log(
                            f"Cumulative master ({batch.get('persistent_master_row_count', 0)} rows): "
                            f"{batch['persistent_master_csv_path']}"
                        )
                    messagebox.showinfo(
                        "Export complete",
                        f"{ok} of {len(results)} succeeded.\n\n"
                        f"Run folder:\n{batch['output_root']}\n\n"
                        f"Cumulative master:\n{batch.get('persistent_master_csv_path', '')}",
                    )

                self.frame.after(0, _finish)
            except Exception as exc:
                self.frame.after(
                    0,
                    lambda: messagebox.showerror("Export", str(exc)),
                )
            finally:
                def _unlock() -> None:
                    self._running = False
                    self.export_btn.configure(state=tk.NORMAL)

                self.frame.after(0, _unlock)

        threading.Thread(target=_worker, daemon=True).start()

    def _open_last_folder(self) -> None:
        if not self._last_output or not Path(self._last_output).is_dir():
            messagebox.showinfo("Open folder", "Run an export first.")
            return
        webbrowser.open(f"file:///{Path(self._last_output).as_posix()}")