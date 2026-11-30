# Author: Satish Chauhan
"""Tools > Transaction CDC sync — transactional replication pre-flight and setup (phase 1: pre-flight)."""

from __future__ import annotations

import json
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any, Dict, List, Optional

try:
    from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll
except ImportError:
    from azure_migration_tool.gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll

try:
    from gui.utils.excel_utils import read_bulk_config_spreadsheet
except ImportError:
    from azure_migration_tool.gui.utils.excel_utils import read_bulk_config_spreadsheet

try:
    from src.replication.transactional_replication import (
        TransactionReplicationConfig,
        run_transaction_replication_preflight,
    )
except ImportError:
    from azure_migration_tool.src.replication.transactional_replication import (
        TransactionReplicationConfig,
        run_transaction_replication_preflight,
    )


class TransactionCdcSyncTab:
    def __init__(self, parent: tk.Widget, main_window: Any) -> None:
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self._thread: Optional[threading.Thread] = None
        self._create_widgets()

    def set_project_path(self, _project_path: Optional[str]) -> None:
        pass

    def _create_widgets(self) -> None:
        shell = ttk.Frame(self.frame)
        shell.pack(fill=tk.BOTH, expand=True)

        hdr = ttk.Frame(shell)
        hdr.pack(fill=tk.X, padx=8, pady=(8, 4))
        tk.Label(hdr, text="Transaction CDC sync", font=("Arial", 12, "bold")).pack(side=tk.LEFT)
        tk.Label(
            hdr,
            text="Pre-flight → distribution → publication → push subscription (no SQL/Agent restarts)",
            fg="gray",
        ).pack(side=tk.LEFT, padx=(12, 0))

        body = ttk.PanedWindow(shell, orient=tk.HORIZONTAL)
        body.pack(fill=tk.BOTH, expand=True, padx=8, pady=4)

        left = ttk.Frame(body)
        right = ttk.Frame(body)
        body.add(left, weight=2)
        body.add(right, weight=3)

        canvas = tk.Canvas(left, highlightthickness=0)
        vsb = ttk.Scrollbar(left, orient=tk.VERTICAL, command=canvas.yview)
        form = ttk.Frame(canvas)
        form.bind("<Configure>", lambda _e: canvas.configure(scrollregion=canvas.bbox("all")))
        win = canvas.create_window((0, 0), window=form, anchor=tk.NW)
        canvas.bind("<Configure>", lambda e: canvas.itemconfig(win, width=e.width))
        bind_canvas_vertical_scroll(canvas, form)
        canvas.configure(yscrollcommand=vsb.set)
        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        vsb.pack(side=tk.RIGHT, fill=tk.Y)

        mw = self.main_window
        r = 0

        def row(label: str, var: tk.Variable, *, width: int = 48) -> None:
            nonlocal r
            ttk.Label(form, text=label).grid(row=r, column=0, sticky=tk.W, padx=4, pady=2)
            ttk.Entry(form, textvariable=var, width=width).grid(row=r, column=1, sticky=tk.EW, padx=4, pady=2)
            r += 1

        self.label_var = tk.StringVar(value="")
        self.src_server_var = mw.shared_src_server
        self.src_db_var = mw.shared_src_db
        self.src_auth_var = mw.shared_src_auth
        self.src_user_var = mw.shared_src_user
        self.src_password_var = mw.shared_src_password
        self.dest_server_var = mw.shared_dest_server
        self.dest_db_var = mw.shared_dest_db
        self.dest_auth_var = mw.shared_dest_auth
        self.dest_user_var = mw.shared_dest_user
        self.dest_password_var = mw.shared_dest_password

        row("Row label", self.label_var)
        row("Source server", self.src_server_var)
        row("Source database", self.src_db_var)
        row("Source auth", self.src_auth_var)
        row("Source user", self.src_user_var)
        row("Source password", self.src_password_var)
        row("Dest MI server", self.dest_server_var)
        row("Dest database", self.dest_db_var)
        row("Dest auth", self.dest_auth_var)
        row("Dest user", self.dest_user_var)
        row("Dest password", self.dest_password_var)

        self.snapshot_unc_var = tk.StringVar(value=r"\\gpitd-shir01.us.pressganey.com\sqlbackups")
        self.subscriber_user_var = tk.StringVar(value="")
        self.subscriber_password_var = tk.StringVar(value="")
        row("Snapshot UNC (distribution)", self.snapshot_unc_var)
        row("Subscriber SQL user (MI)", self.subscriber_user_var)
        row("Subscriber SQL password", self.subscriber_password_var)

        ttk.Label(form, text="Tables (schema.table, comma-separated)").grid(
            row=r, column=0, sticky=tk.NW, padx=4, pady=2
        )
        self.tables_text = scrolledtext.ScrolledText(form, height=5, width=50)
        self.tables_text.grid(row=r, column=1, sticky=tk.EW, padx=4, pady=2)
        r += 1

        self.skip_unc_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(form, text="Fast UNC (skip write probe)", variable=self.skip_unc_var).grid(
            row=r, column=1, sticky=tk.W, padx=4, pady=4
        )
        r += 1

        btn_row = ttk.Frame(form)
        btn_row.grid(row=r, column=0, columnspan=2, sticky=tk.W, padx=4, pady=8)
        ttk.Button(btn_row, text="Run pre-flight", command=self._run_preflight, width=16).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(btn_row, text="Import row…", command=self._import_row, width=12).pack(side=tk.LEFT, padx=2)
        self.run_full_btn = ttk.Button(
            btn_row,
            text="Run full setup (soon)",
            command=lambda: messagebox.showinfo(
                "Transaction CDC sync",
                "Pre-flight only is implemented.\n\n"
                "After pre-flight passes, provide MI SQL login for subscriber agents "
                "before distribution/publication steps land.",
            ),
            width=18,
            state=tk.DISABLED,
        )
        self.run_full_btn.pack(side=tk.LEFT, padx=2)

        form.columnconfigure(1, weight=1)

        ttk.Label(right, text="Log").pack(anchor=tk.W, padx=4)
        self.log_text = scrolledtext.ScrolledText(right, height=28, state=tk.DISABLED)
        self.log_text.pack(fill=tk.BOTH, expand=True, padx=4, pady=4)

        self.status_var = tk.StringVar(value="Ready.")
        ttk.Label(shell, textvariable=self.status_var).pack(anchor=tk.W, padx=8, pady=(0, 8))

    def _append_log(self, msg: str) -> None:
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.insert(tk.END, msg + "\n")
        self.log_text.see(tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _clear_log(self) -> None:
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.delete("1.0", tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _build_config(self) -> TransactionReplicationConfig:
        tables_raw = self.tables_text.get("1.0", tk.END).strip()
        tables: List[str] = [t.strip() for t in tables_raw.replace(";", ",").split(",") if t.strip()]
        row: Dict[str, Any] = {
            "row_label": self.label_var.get().strip(),
            "src_server": self.src_server_var.get().strip(),
            "src_db": self.src_db_var.get().strip(),
            "src_auth": self.src_auth_var.get().strip(),
            "src_user": self.src_user_var.get().strip(),
            "src_password": self.src_password_var.get().strip() or None,
            "dest_server": self.dest_server_var.get().strip(),
            "dest_db": self.dest_db_var.get().strip(),
            "dest_auth": self.dest_auth_var.get().strip(),
            "dest_user": self.dest_user_var.get().strip(),
            "dest_password": self.dest_password_var.get().strip() or None,
            "snapshot_unc_path": self.snapshot_unc_var.get().strip(),
            "replication_tables": tables,
            "subscriber_sql_user": self.subscriber_user_var.get().strip(),
            "subscriber_sql_password": self.subscriber_password_var.get().strip() or None,
            "skip_unc_probe": self.skip_unc_var.get(),
            "dest_managed_instance": True,
        }
        return TransactionReplicationConfig.from_row(row)

    def _run_preflight(self) -> None:
        if self._thread and self._thread.is_alive():
            messagebox.showwarning("Transaction CDC sync", "A check is already running.")
            return
        cfg = self._build_config()
        if not cfg.src_server or not cfg.src_db or not cfg.dest_server:
            messagebox.showerror("Transaction CDC sync", "Source server/database and destination MI server are required.")
            return

        self._clear_log()
        self.status_var.set("Pre-flight running…")

        def worker() -> None:
            def log_cb(msg: str) -> None:
                self.frame.after(0, lambda m=msg: self._append_log(m))

            result = run_transaction_replication_preflight(cfg, log_cb)
            summary = "\n".join(result.summary_lines())

            def done() -> None:
                self._append_log("")
                self._append_log(summary)
                self.status_var.set("Pre-flight PASS" if result.passed else "Pre-flight FAIL")
                if not result.passed:
                    messagebox.showwarning("Transaction CDC sync", summary[:1200])
                else:
                    messagebox.showinfo("Transaction CDC sync", summary[:1200])

            self.frame.after(0, done)

        self._thread = threading.Thread(target=worker, daemon=True)
        self._thread.start()

    def _import_row(self) -> None:
        path = filedialog.askopenfilename(
            title="Import prerequisites spreadsheet row",
            filetypes=[("Excel/CSV", "*.xlsx *.xls *.csv"), ("All", "*.*")],
        )
        if not path:
            return
        try:
            rows = read_bulk_config_spreadsheet(path)
        except Exception as ex:
            messagebox.showerror("Import", str(ex)[:500])
            return
        if not rows:
            messagebox.showinfo("Import", "No rows found.")
            return
        row = rows[0]
        self.label_var.set(str(row.get("row_label") or row.get("label") or ""))
        for key, var in (
            ("src_server", self.src_server_var),
            ("src_db", self.src_db_var),
            ("src_auth", self.src_auth_var),
            ("src_user", self.src_user_var),
            ("dest_server", self.dest_server_var),
            ("dest_db", self.dest_db_var),
            ("dest_auth", self.dest_auth_var),
            ("dest_user", self.dest_user_var),
        ):
            val = row.get(key)
            if val is not None and str(val).strip():
                var.set(str(val).strip())
        unc = (
            str(row.get("backup_unc_path") or row.get("local_backup_path") or row.get("snapshot_unc_path") or "")
        ).strip()
        if unc:
            self.snapshot_unc_var.set(unc)
        self._append_log(f"Imported first row from {path}\n{json.dumps({k: row.get(k) for k in sorted(row) if k.endswith('_server') or k.endswith('_db')}, indent=2)}")