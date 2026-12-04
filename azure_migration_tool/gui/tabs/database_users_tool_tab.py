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
        resolve_platform,
    )
except ImportError:
    from azure_migration_tool.src.inventory.database_users_export import (
        export_database_users_batch,
        resolve_platform,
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
            text="1. Add or import databases   2. Select rows (optional)   3. Export to a folder",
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
        ttk.Button(row_btn, text="Edit…", command=self._edit_row_dialog, width=8).pack(side=tk.LEFT, padx=2)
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
        label = str(row.get("row_label") or row.get("src_db") or "—")
        values = (
            label,
            self._platform_label(row),
            row.get("src_server", ""),
            row.get("src_db", ""),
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
        out_dir = filedialog.askdirectory(
            title="Choose export folder (parent)",
            initialdir=os.path.dirname(default_dir),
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
        self.status_var.set(f"Exporting {len(rows_to_run)} database(s)…")

        include_groups = self.include_db2_groups_var.get()

        def _worker() -> None:
            try:
                batch = export_database_users_batch(
                    rows_to_run,
                    export_root,
                    include_db2_groups=include_groups,
                    on_log=lambda m: self._log(m),
                )
                self._last_output = batch["output_root"]

                def _finish() -> None:
                    ok = 0
                    for iid, res_row in zip(row_ids, batch["results"]):
                        self._status[iid] = "OK" if res_row.ok else "FAIL"
                        self._refresh_tree_row(iid)
                        if res_row.ok:
                            ok += 1
                    self.status_var.set(
                        f"Done: {ok}/{len(rows_to_run)} OK — {batch['output_root']}"
                    )
                    self._log(f"Manifest: {batch['manifest_path']}")
                    messagebox.showinfo(
                        "Export complete",
                        f"{ok} of {len(rows_to_run)} succeeded.\n\n{batch['output_root']}",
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