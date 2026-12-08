# Author: Satish Chauhan

"""MySQL / MariaDB logical migration (mydumper + myloader) — minimal UI."""

from __future__ import annotations

import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any, Callable, Optional

from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll
from gui.utils.db_types import default_port_for_db_type
from gui.widgets.connection_widget import ConnectionWidget

try:
    from src.migration.mydumper_migration import (
        MydumperOptions,
        MysqlEndpoint,
        default_dump_dir,
        preflight,
        run_full_migration,
        run_mydumper,
        run_myloader,
        test_mysql_endpoint,
    )
    from src.utils.mydumper_tools import (
        install_instructions,
        migration_engine_ready,
        migration_tools_ui_status,
        prepare_mydumper_env,
        run_download_scripts,
    )
except ImportError:
    from azure_migration_tool.src.migration.mydumper_migration import (
        MydumperOptions,
        MysqlEndpoint,
        default_dump_dir,
        preflight,
        run_full_migration,
        run_mydumper,
        run_myloader,
        test_mysql_endpoint,
    )
    from azure_migration_tool.src.utils.mydumper_tools import (
        install_instructions,
        migration_engine_ready,
        migration_tools_ui_status,
        prepare_mydumper_env,
        run_download_scripts,
    )


class MydumperTab:
    """MariaDB/MySQL logical dump and load."""

    def __init__(self, parent: tk.Widget, main_window: Any) -> None:
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self.project_path: Optional[Path] = None
        self._busy = False
        self._cancel = threading.Event()
        self._default_work_dir = Path.home() / "AzureMigrationTool" / "mydumper_work"
        self.work_dir_var = tk.StringVar(value=str(self._default_work_dir))
        self.dump_dir_var = tk.StringVar()
        self._create_widgets()
        self._refresh_tool_status()

    def set_project_path(self, project_path: Optional[str]) -> None:
        self.project_path = Path(project_path) if project_path else None
        if self.project_path and self.project_path.is_dir():
            self.work_dir_var.set(str(self.project_path / "mydumper_work"))
        else:
            self.work_dir_var.set(str(self._default_work_dir))

    def _create_widgets(self) -> None:
        canvas = tk.Canvas(self.frame, highlightthickness=0)
        scrollbar = ttk.Scrollbar(self.frame, orient="vertical", command=canvas.yview)
        scrollable = ttk.Frame(canvas)
        scrollable.bind("<Configure>", lambda e: canvas.configure(scrollregion=canvas.bbox("all")))
        win = canvas.create_window((0, 0), window=scrollable, anchor="nw")

        def _on_cfg(event: tk.Event) -> None:
            canvas.itemconfig(win, width=event.width)

        canvas.bind("<Configure>", _on_cfg)
        canvas.configure(yscrollcommand=scrollbar.set)
        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        bind_canvas_vertical_scroll(canvas, scrollable)

        tk.Label(scrollable, text="MySQL logical migration", font=("Arial", 14, "bold")).pack(
            pady=(10, 2)
        )
        tk.Label(
            scrollable,
            text="Copy a database from MariaDB or MySQL into Azure Database for MySQL.",
            fg="gray",
        ).pack(pady=(0, 8))

        setup = ttk.Frame(scrollable)
        setup.pack(fill=tk.X, padx=10, pady=(0, 8))
        self.tool_status_var = tk.StringVar(value="Checking setup…")
        tk.Label(setup, textvariable=self.tool_status_var, wraplength=880, justify=tk.LEFT).pack(
            side=tk.LEFT, fill=tk.X, expand=True
        )
        self.install_tools_btn = ttk.Button(
            setup, text="Install migration tools", command=self._download_tools, width=22
        )
        self.install_tools_btn.pack(side=tk.RIGHT, padx=(8, 0))

        conn = ttk.Frame(scrollable)
        conn.pack(fill=tk.X, padx=10, pady=4)
        left = ttk.LabelFrame(conn, text="Source", padding=8)
        left.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=(0, 4))
        right = ttk.LabelFrame(conn, text="Target (Azure MySQL)", padding=8)
        right.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=(4, 0))

        self.src_server_var = tk.StringVar()
        self.src_db_var = tk.StringVar()
        self.src_auth_var = tk.StringVar(value="sql")
        self.src_user_var = tk.StringVar()
        self.src_password_var = tk.StringVar()
        self.src_db_type_var = tk.StringVar(value="mariadb")
        self.src_port_var = tk.StringVar(value="3306")
        self.src_ssl_var = tk.BooleanVar(value=False)

        self.dest_server_var = tk.StringVar()
        self.dest_db_var = tk.StringVar()
        self.dest_auth_var = tk.StringVar(value="sql")
        self.dest_user_var = tk.StringVar()
        self.dest_password_var = tk.StringVar()
        self.dest_db_type_var = tk.StringVar(value="mysql")
        self.dest_port_var = tk.StringVar(value="3306")
        self.dest_ssl_var = tk.BooleanVar(value=True)

        self.src_db_var.trace_add("write", self._on_source_db_changed)
        self.dest_server_var.trace_add("write", self._on_target_server_changed)

        ConnectionWidget(
            left,
            server_var=self.src_server_var,
            db_var=self.src_db_var,
            auth_var=self.src_auth_var,
            user_var=self.src_user_var,
            password_var=self.src_password_var,
            label_text="",
            db_type_var=self.src_db_type_var,
            port_var=self.src_port_var,
        )
        ConnectionWidget(
            right,
            server_var=self.dest_server_var,
            db_var=self.dest_db_var,
            auth_var=self.dest_auth_var,
            user_var=self.dest_user_var,
            password_var=self.dest_password_var,
            label_text="",
            db_type_var=self.dest_db_type_var,
            port_var=self.dest_port_var,
        )

        paths_frame = ttk.LabelFrame(scrollable, text="Backup files", padding=8)
        paths_frame.pack(fill=tk.X, padx=10, pady=4)
        row_bk = ttk.Frame(paths_frame)
        row_bk.pack(fill=tk.X, pady=2)
        ttk.Label(row_bk, text="Save backup to").pack(side=tk.LEFT)
        ttk.Entry(row_bk, textvariable=self.work_dir_var, width=52).pack(
            side=tk.LEFT, padx=6, fill=tk.X, expand=True
        )
        ttk.Button(row_bk, text="Browse…", command=self._browse_work_dir).pack(side=tk.LEFT)
        row_rs = ttk.Frame(paths_frame)
        row_rs.pack(fill=tk.X, pady=2)
        ttk.Label(row_rs, text="Restore from").pack(side=tk.LEFT)
        ttk.Entry(row_rs, textvariable=self.dump_dir_var, width=52).pack(
            side=tk.LEFT, padx=6, fill=tk.X, expand=True
        )
        ttk.Button(row_rs, text="Browse…", command=self._browse_dump_dir).pack(side=tk.LEFT)
        tk.Label(
            paths_frame,
            text="Backup creates a new folder under “Save backup to”. Restore uses the folder you pick (contains dump.sql or mydumper files).",
            fg="gray",
            wraplength=880,
            justify=tk.LEFT,
        ).pack(anchor=tk.W, pady=(4, 0))

        run = ttk.LabelFrame(scrollable, text="Actions", padding=8)
        run.pack(fill=tk.X, padx=10, pady=12)
        btn_row = ttk.Frame(run)
        btn_row.pack(fill=tk.X)
        self.backup_btn = ttk.Button(
            btn_row, text="Backup only", command=self._run_dump, width=14
        )
        self.backup_btn.pack(side=tk.LEFT, padx=2)
        self.restore_btn = ttk.Button(
            btn_row, text="Restore only", command=self._run_load, width=14
        )
        self.restore_btn.pack(side=tk.LEFT, padx=2)
        self.start_btn = ttk.Button(
            btn_row, text="Migrate (backup + restore)", command=self._run_full, width=22
        )
        self.start_btn.pack(side=tk.LEFT, padx=8)
        ttk.Button(btn_row, text="Check connections", command=self._check_connections, width=16).pack(
            side=tk.LEFT, padx=2
        )
        self.cancel_btn = ttk.Button(
            btn_row, text="Cancel", command=self._request_cancel, width=10, state=tk.DISABLED
        )
        self.cancel_btn.pack(side=tk.LEFT, padx=8)

        self.show_advanced_var = tk.BooleanVar(value=False)
        adv_toggle = ttk.Checkbutton(
            scrollable,
            text="Show advanced options",
            variable=self.show_advanced_var,
            command=self._toggle_advanced,
        )
        adv_toggle.pack(anchor=tk.W, padx=12)

        self.advanced_frame = ttk.LabelFrame(scrollable, text="Advanced", padding=8)
        self.threads_var = tk.StringVar(value="4")
        ttk.Label(self.advanced_frame, text="Parallel threads (mydumper)").grid(
            row=0, column=0, sticky=tk.W
        )
        ttk.Spinbox(self.advanced_frame, from_=1, to=32, width=6, textvariable=self.threads_var).grid(
            row=0, column=1, sticky=tk.W, padx=6
        )

        log_frame = ttk.LabelFrame(scrollable, text="Log", padding=4)
        log_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=(8, 10))
        self.log_text = scrolledtext.ScrolledText(log_frame, height=14, wrap=tk.WORD, font=("Consolas", 9))
        self.log_text.pack(fill=tk.BOTH, expand=True)

    def _toggle_advanced(self) -> None:
        if self.show_advanced_var.get():
            self.advanced_frame.pack(fill=tk.X, padx=10, pady=4)
        else:
            self.advanced_frame.pack_forget()

    def _on_source_db_changed(self, *_: object) -> None:
        if (self.dest_db_var.get() or "").strip():
            return
        name = (self.src_db_var.get() or "").strip()
        if name:
            self.dest_db_var.set(name)

    def _on_target_server_changed(self, *_: object) -> None:
        host = (self.dest_server_var.get() or "").lower()
        if "database.azure.com" in host or "mysql.database.azure.com" in host:
            self.dest_ssl_var.set(True)

    def _log(self, msg: str) -> None:
        def _append() -> None:
            self.log_text.insert(tk.END, msg + "\n")
            self.log_text.see(tk.END)

        self.frame.after(0, _append)
        if hasattr(self.main_window, "update_status"):
            self.main_window.update_status((msg or "")[:120])

    def _set_busy(self, busy: bool) -> None:
        self._busy = busy
        state = tk.DISABLED if busy else tk.NORMAL
        self.backup_btn.configure(state=state)
        self.restore_btn.configure(state=state)
        self.start_btn.configure(state=state)
        self.cancel_btn.configure(state=tk.NORMAL if busy else tk.DISABLED)

    def _refresh_tool_status(self) -> None:
        prepare_mydumper_env()
        line, detail, can_migrate = migration_tools_ui_status()
        self.tool_status_var.set(line)
        if detail:
            self._log(detail)
        if can_migrate:
            self.install_tools_btn.configure(text="Update tools")
        else:
            self.install_tools_btn.configure(text="Install migration tools")

    def _ensure_engine_or_prompt(self) -> bool:
        if migration_engine_ready():
            return True
        if messagebox.askyesno(
            "Setup required",
            install_instructions() + "\n\nInstall migration tools now?",
        ):
            self._download_tools(blocking=True)
            return migration_engine_ready()
        return False

    def _download_tools(self, blocking: bool = False) -> None:
        if self._busy and not blocking:
            return

        def work() -> None:
            self._log("Installing migration components…")
            ok, msg = run_download_scripts(allow_partial_mydumper=True, log=self._log)
            self._log(msg)
            self.frame.after(0, self._refresh_tool_status)
            if ok and migration_engine_ready():
                self.frame.after(
                    0,
                    lambda: messagebox.showinfo(
                        "Install migration tools",
                        "Migration tools are ready. You can start migration.",
                    ),
                )
            else:
                self.frame.after(0, lambda: messagebox.showwarning("Install migration tools", msg))

        if blocking:
            work()
        else:
            self._run_in_thread(work, disable_start=False)

    def _browse_work_dir(self) -> None:
        path = filedialog.askdirectory(title="Staging folder")
        if path:
            self.work_dir_var.set(path)

    def _browse_dump_dir(self) -> None:
        path = filedialog.askdirectory(title="Dump folder")
        if path:
            self.dump_dir_var.set(path)

    def _parse_port(self, raw: str, db_type: str) -> int:
        text = (raw or "").strip()
        if not text:
            return default_port_for_db_type(db_type)
        try:
            return int(text)
        except ValueError:
            return default_port_for_db_type(db_type)

    def _source_endpoint(self) -> MysqlEndpoint:
        return MysqlEndpoint(
            host=(self.src_server_var.get() or "").strip(),
            port=self._parse_port(self.src_port_var.get(), self.src_db_type_var.get()),
            user=(self.src_user_var.get() or "").strip(),
            password=self.src_password_var.get() or "",
            database=(self.src_db_var.get() or "").strip(),
            use_ssl=bool(self.src_ssl_var.get()),
        )

    def _target_endpoint(self) -> MysqlEndpoint:
        return MysqlEndpoint(
            host=(self.dest_server_var.get() or "").strip(),
            port=self._parse_port(self.dest_port_var.get(), self.dest_db_type_var.get()),
            user=(self.dest_user_var.get() or "").strip(),
            password=self.dest_password_var.get() or "",
            database=(self.dest_db_var.get() or "").strip(),
            use_ssl=bool(self.dest_ssl_var.get()),
        )

    def _migration_options(self) -> MydumperOptions:
        try:
            threads = int((self.threads_var.get() or "4").strip())
        except ValueError:
            threads = 4
        return MydumperOptions(
            threads=max(1, threads),
            compress=True,
            less_locking=True,
            routines=True,
            triggers=True,
            events=False,
            table_regex="",
            mydumper_exe="",
            myloader_exe="",
        )

    def _validate_source(self) -> Optional[str]:
        ep = self._source_endpoint()
        if not ep.host or not ep.database:
            return "Enter the source server and database."
        if not ep.user:
            return "Enter the source user name."
        return None

    def _validate_target(self) -> Optional[str]:
        ep = self._target_endpoint()
        if not ep.host or not ep.database:
            return "Enter the target server and database."
        if not ep.user:
            return "Enter the target user name."
        return None

    def _resolve_dump_dir(self, *, for_load: bool) -> Path:
        custom = (self.dump_dir_var.get() or "").strip()
        if custom:
            p = Path(custom)
            if for_load and not p.is_dir():
                raise ValueError(f"Dump folder not found:\n{p}")
            return p
        work = Path((self.work_dir_var.get() or "").strip() or ".")
        return default_dump_dir(work, self._source_endpoint().database)

    def _run_in_thread(self, worker: Callable[[], None], *, disable_start: bool = True) -> None:
        if self._busy:
            return
        self._cancel.clear()
        if disable_start:
            self._set_busy(True)

        def _wrap() -> None:
            try:
                worker()
            except Exception as e:
                self._log(f"ERROR: {e}")
                self.frame.after(0, lambda: messagebox.showerror("MySQL migration", str(e)))
            finally:
                if disable_start:
                    self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=_wrap, daemon=True).start()

    def _request_cancel(self) -> None:
        self._cancel.set()
        self._log("Cancel requested…")

    def _check_connections(self) -> None:
        err = self._validate_source() or self._validate_target()
        if err:
            messagebox.showwarning("Check connections", err)
            return

        def work() -> None:
            self._log("Checking source…")
            ok_s, msg_s = test_mysql_endpoint(self._source_endpoint())
            self._log(msg_s)
            self._log("Checking target…")
            ok_t, msg_t = test_mysql_endpoint(self._target_endpoint())
            self._log(msg_t)
            if ok_s and ok_t:
                self.frame.after(
                    0, lambda: messagebox.showinfo("Check connections", "Source and target are reachable.")
                )
            else:
                self.frame.after(
                    0,
                    lambda: messagebox.showwarning(
                        "Check connections", "One or both connections failed — see the log."
                    ),
                )

        self._run_in_thread(work, disable_start=False)

    def _run_full(self) -> None:
        err = self._validate_source() or self._validate_target()
        if err:
            messagebox.showwarning("Start migration", err)
            return
        if not self._ensure_engine_or_prompt():
            return
        source = self._source_endpoint()
        target = self._target_endpoint()
        opts = self._migration_options()
        work_dir = Path((self.work_dir_var.get() or "").strip() or ".")
        dump_custom = (self.dump_dir_var.get() or "").strip()
        dump_dir = Path(dump_custom) if dump_custom else None

        def work() -> None:
            self._log("Running preflight…")
            ok, lines = preflight(source, target, opts, test_target=True)
            for line in lines:
                self._log(line)
            if not ok:
                raise RuntimeError("Preflight failed — fix connection or setup issues above.")
            self._log("Starting migration (dump then load)…")
            out = run_full_migration(
                source,
                target,
                work_dir,
                opts,
                self._log,
                dump_dir=dump_dir,
                cancel=self._cancel,
            )
            self.dump_dir_var.set(str(out))
            self._log("Migration finished.")
            self.frame.after(
                0, lambda: messagebox.showinfo("Start migration", "Migration completed successfully.")
            )

        self._run_in_thread(work)

    def _run_dump(self) -> None:
        err = self._validate_source()
        if err:
            messagebox.showwarning("Backup only", err)
            return
        if not self._ensure_engine_or_prompt():
            return
        source = self._source_endpoint()
        opts = self._migration_options()
        out = self._resolve_dump_dir(for_load=False)

        def work() -> None:
            self._log(f"Backing up to {out}…")
            run_mydumper(source, out, opts, self._log, cancel=self._cancel)
            self.dump_dir_var.set(str(out))
            self._log("Backup finished.")
            self.frame.after(
                0,
                lambda: messagebox.showinfo("Backup only", f"Backup completed.\n\n{out}"),
            )

        self._run_in_thread(work)

    def _run_load(self) -> None:
        err = self._validate_target()
        if err:
            messagebox.showwarning("Restore only", err)
            return
        dump_path = (self.dump_dir_var.get() or "").strip()
        if not dump_path:
            messagebox.showwarning(
                "Restore only",
                "Choose a folder under Restore from (previous backup).",
            )
            return
        if not self._ensure_engine_or_prompt():
            return
        try:
            inp = self._resolve_dump_dir(for_load=True)
        except ValueError as e:
            messagebox.showwarning("Restore only", str(e))
            return
        target = self._target_endpoint()
        opts = self._migration_options()

        def work() -> None:
            self._log(f"Restoring from {inp}…")
            run_myloader(target, inp, opts, self._log, cancel=self._cancel)
            self._log("Restore finished.")
            self.frame.after(0, lambda: messagebox.showinfo("Restore only", "Restore completed successfully."))

        self._run_in_thread(work)