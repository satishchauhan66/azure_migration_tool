# Author: Satish Chauhan

"""MySQL / MariaDB logical migration — simple end-user UI."""

from __future__ import annotations

import threading
import tkinter as tk
from pathlib import Path
from queue import SimpleQueue
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any, Callable, Optional

from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll, unregister_canvas_scroll
from gui.utils.db_types import default_port_for_db_type
from gui.widgets.connection_widget import ConnectionWidget, MYSQL_ENTRA_AUTHS

try:
    from src.migration.mydumper_migration import (
        MydumperOptions,
        MysqlEndpoint,
        estimate_mysql_database_bytes,
        preflight,
        run_full_migration,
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
        estimate_mysql_database_bytes,
        preflight,
        run_full_migration,
    )
    from azure_migration_tool.src.utils.mydumper_tools import (
        install_instructions,
        migration_engine_ready,
        migration_tools_ui_status,
        prepare_mydumper_env,
        run_download_scripts,
    )


def _fmt_bytes(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024**2:
        return f"{n / 1024:.1f} KB"
    if n < 1024**3:
        return f"{n / 1024**2:.1f} MB"
    return f"{n / 1024**3:.2f} GB"


class MydumperTab:
    """MariaDB/MySQL logical dump and load."""

    def __init__(self, parent: tk.Widget, main_window: Any) -> None:
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self.owner = self.frame.winfo_toplevel()
        self._ui_queue = SimpleQueue()
        self._installing = False
        self.project_path: Optional[Path] = None
        self._busy = False
        self._cancel = threading.Event()
        self._est_bytes = 0
        self._default_work_dir = Path.home() / "AzureMigrationTool" / "mydumper_work"
        self.work_dir_var = tk.StringVar(value=str(self._default_work_dir))
        self.dump_dir_var = tk.StringVar()
        self._create_widgets()
        self._refresh_tool_status()
        self._apply_saved_mysql_profiles()
        self._poll_ui()

    def _poll_ui(self) -> None:
        try:
            # Yield to Tk between batches, even for a very chatty dump process.
            for _ in range(100):
                if self._ui_queue.empty() or not self.frame.winfo_exists():
                    break
                self._ui_queue.get()()
        finally:
            if self.frame.winfo_exists():
                self._poll_id = self.frame.after(75, self._poll_ui)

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

        tk.Label(
            scrollable,
            text="Copy database to Azure MySQL",
            font=("Segoe UI", 15, "bold"),
        ).pack(pady=(12, 2), padx=10, anchor=tk.W)
        tk.Label(
            scrollable,
            text="Backs up your on-prem MariaDB/MySQL database, then loads it into Azure.",
            fg="gray",
            font=("Segoe UI", 10),
        ).pack(pady=(0, 10), padx=10, anchor=tk.W)

        setup = ttk.Frame(scrollable)
        setup.pack(fill=tk.X, padx=10, pady=(0, 6))
        self.tool_status_var = tk.StringVar(value="Checking setup…")
        tk.Label(
            setup,
            textvariable=self.tool_status_var,
            wraplength=720,
            justify=tk.LEFT,
            font=("Segoe UI", 9),
        ).pack(side=tk.LEFT, fill=tk.X, expand=True)
        self.install_tools_btn = ttk.Button(
            setup, text="Set up tools", command=self._download_tools, width=12
        )
        self.install_tools_btn.pack(side=tk.RIGHT, padx=(8, 0))

        conn = ttk.Frame(scrollable)
        conn.pack(fill=tk.X, padx=10, pady=4)
        conn.columnconfigure((0, 1), weight=1, uniform="endpoint")
        left = ttk.LabelFrame(conn, text="Where data is now (source)", padding=8)
        left.grid(row=0, column=0, sticky="nsew", padx=(0, 4))
        right = ttk.LabelFrame(conn, text="Where data is going (Azure MySQL)", padding=8)
        right.grid(row=0, column=1, sticky="nsew", padx=(4, 0))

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
        self.dest_auth_var = tk.StringVar(value="entra_mfa")
        self.dest_user_var = tk.StringVar()
        self.dest_password_var = tk.StringVar()
        self.dest_db_type_var = tk.StringVar(value="mysql")
        self.dest_port_var = tk.StringVar(value="3306")
        self.dest_ssl_var = tk.BooleanVar(value=True)

        self._auto_target = True
        self.src_db_var.trace_add("write", self._on_source_db_changed)
        self.dest_db_var.trace_add("write", self._on_target_db_changed)

        self.source_widget = ConnectionWidget(
            left,
            server_var=self.src_server_var,
            db_var=self.src_db_var,
            auth_var=self.src_auth_var,
            user_var=self.src_user_var,
            password_var=self.src_password_var,
            label_text="",
            db_type_var=self.src_db_type_var,
            port_var=self.src_port_var,
            mysql_migration=True,
        )
        self.target_widget = ConnectionWidget(
            right,
            server_var=self.dest_server_var,
            db_var=self.dest_db_var,
            auth_var=self.dest_auth_var,
            user_var=self.dest_user_var,
            password_var=self.dest_password_var,
            label_text="",
            db_type_var=self.dest_db_type_var,
            port_var=self.dest_port_var,
            mysql_migration=True,
        )

        paths_frame = ttk.LabelFrame(scrollable, text="Backup location", padding=8)
        paths_frame.pack(fill=tk.X, padx=10, pady=6)
        row_bk = ttk.Frame(paths_frame)
        row_bk.pack(fill=tk.X, pady=2)
        ttk.Label(row_bk, text="Folder on this PC").pack(side=tk.LEFT)
        ttk.Entry(row_bk, textvariable=self.work_dir_var, width=48).pack(
            side=tk.LEFT, padx=6, fill=tk.X, expand=True
        )
        ttk.Button(row_bk, text="Browse…", command=self._browse_work_dir).pack(side=tk.LEFT)
        self.est_size_var = tk.StringVar(value="Estimated database size: —")
        tk.Label(
            paths_frame,
            textvariable=self.est_size_var,
            fg="#333",
            font=("Segoe UI", 9),
        ).pack(anchor=tk.W, pady=(6, 0))
        ttk.Button(
            paths_frame,
            text="Refresh size estimate",
            command=self._refresh_size_estimate,
            width=20,
        ).pack(anchor=tk.W, pady=(4, 0))

        opt_row = ttk.Frame(scrollable)
        opt_row.pack(fill=tk.X, padx=10, pady=(2, 4))
        ttk.Label(opt_row, text="Parallel workers").pack(side=tk.LEFT)
        self.threads_var = tk.IntVar(value=8)
        ttk.Spinbox(
            opt_row,
            from_=1,
            to=32,
            textvariable=self.threads_var,
            width=5,
        ).pack(side=tk.LEFT, padx=(6, 8))
        tk.Label(
            opt_row,
            text="(1–32; try 8–16 for Entra restore — stay under Azure max_connections)",
            fg="gray",
            font=("Segoe UI", 9),
        ).pack(side=tk.LEFT)

        prog = ttk.LabelFrame(scrollable, text="Progress", padding=10)
        prog.pack(fill=tk.X, padx=10, pady=6)
        self.phase_var = tk.StringVar(value="Ready — click Start migration when connections are filled in.")
        tk.Label(prog, textvariable=self.phase_var, font=("Segoe UI", 10)).pack(anchor=tk.W)
        self.overall_progress = ttk.Progressbar(prog, mode="determinate", maximum=100, length=400)
        self.overall_progress.pack(fill=tk.X, pady=(8, 4))
        self.overall_pct_var = tk.StringVar(value="Overall: 0%")
        tk.Label(prog, textvariable=self.overall_pct_var, font=("Segoe UI", 9), fg="gray").pack(anchor=tk.W)
        self.step_progress = ttk.Progressbar(prog, mode="determinate", maximum=100, length=400)
        self.step_progress.pack(fill=tk.X, pady=(8, 4))
        self.step_pct_var = tk.StringVar(value="")
        tk.Label(prog, textvariable=self.step_pct_var, font=("Segoe UI", 9), fg="gray").pack(anchor=tk.W)
        self.chunks_var = tk.StringVar(value="")
        tk.Label(prog, textvariable=self.chunks_var, font=("Segoe UI", 9), fg="#555").pack(anchor=tk.W)
        self.disk_var = tk.StringVar(value="")
        tk.Label(prog, textvariable=self.disk_var, font=("Segoe UI", 9), fg="#444").pack(anchor=tk.W, pady=(4, 0))
        self.activity_var = tk.StringVar(value="")
        tk.Label(
            prog,
            textvariable=self.activity_var,
            font=("Segoe UI", 9),
            fg="#1e40af",
            wraplength=700,
            justify=tk.LEFT,
        ).pack(anchor=tk.W, pady=(6, 0))

        run = ttk.Frame(scrollable)
        run.pack(fill=tk.X, padx=10, pady=12)
        self.start_btn = ttk.Button(
            run,
            text="Start migration",
            command=self._run_full,
            width=18,
        )
        self.start_btn.pack(side=tk.LEFT, padx=(0, 8))
        self.cancel_btn = ttk.Button(
            run,
            text="Cancel",
            command=self._request_cancel,
            width=10,
            state=tk.DISABLED,
        )
        self.cancel_btn.pack(side=tk.LEFT)

        self.show_log_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(
            scrollable,
            text="Show technical log",
            variable=self.show_log_var,
            command=self._toggle_log,
        ).pack(anchor=tk.W, padx=12)

        self.log_frame = ttk.LabelFrame(scrollable, text="Log", padding=4)
        self.log_text = scrolledtext.ScrolledText(
            self.log_frame, height=10, wrap=tk.WORD, font=("Consolas", 9)
        )
        self.log_text.pack(fill=tk.BOTH, expand=True)
        bind_canvas_vertical_scroll(canvas, scrollable)
        self._toggle_log()

        def on_destroy(event):
            if event.widget is self.frame:
                unregister_canvas_scroll(canvas, scrollable)
                self.frame.after_cancel(self._poll_id)

        self.frame.bind("<Destroy>", on_destroy, add="+")

    def _toggle_log(self) -> None:
        if self.show_log_var.get():
            self.log_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=(4, 10))
        else:
            self.log_frame.pack_forget()

    def _refresh_size_estimate(self) -> None:
        err = self._validate_source()
        if err:
            self.est_size_var.set(f"Estimated database size: ({err})")
            return

        ep = self._source_endpoint()
        self.est_size_var.set("Estimating source size…")

        def work() -> None:
            size = estimate_mysql_database_bytes(ep, log=self._auth_log)

            def ui() -> None:
                if self._source_endpoint() != ep:
                    return
                self._est_bytes = size
                if size > 0:
                    self.est_size_var.set(f"Estimated database size on source: ~{_fmt_bytes(size)}")
                else:
                    self.est_size_var.set(
                        "Estimated database size: unavailable (check source connection)"
                    )

            self._ui_queue.put(ui)

        threading.Thread(target=work, daemon=True).start()

    def _apply_saved_mysql_profiles(self) -> None:
        try:
            from gui.utils.server_config import load_saved_servers
        except ImportError:
            from azure_migration_tool.gui.utils.server_config import load_saved_servers

        profiles = load_saved_servers()
        if not (self.src_server_var.get() or "").strip():
            for row in profiles:
                if not isinstance(row, dict):
                    continue
                db_type = (row.get("db_type") or "").strip().lower()
                if db_type not in ("mariadb", "mysql"):
                    continue
                if db_type == "mysql" and "database.azure.com" in (row.get("server") or "").lower():
                    continue
                self._fill_endpoint_vars(row, source=True)
                break
        if not (self.dest_server_var.get() or "").strip():
            for row in profiles:
                if not isinstance(row, dict):
                    continue
                if (row.get("db_type") or "").strip().lower() != "mysql":
                    continue
                if "database.azure.com" not in (row.get("server") or "").lower():
                    continue
                self._fill_endpoint_vars(row, source=False)
                break
        if self.src_auth_var.get() == "sql" and not self._validate_source():
            self._refresh_size_estimate()

    def _fill_endpoint_vars(self, row: dict, *, source: bool) -> None:
        widget = self.source_widget if source else self.target_widget
        profile = dict(row)
        profile["auth"] = (row.get("auth") or ("sql" if source else "entra_mfa")).strip().lower()
        profile["db_type"] = (row.get("db_type") or ("mariadb" if source else "mysql")).strip().lower()
        widget._apply_saved_server_config(profile, record_history=False)
        if not source and not self.dest_db_var.get():
            self._on_source_db_changed()

    def _on_target_db_changed(self, *_: object) -> None:
        self._auto_target = not self.dest_db_var.get().strip()

    def _on_source_db_changed(self, *_: object) -> None:
        self._est_bytes = 0
        self.est_size_var.set("Estimated database size: —")
        if self._auto_target:
            self.dest_db_var.set(self.src_db_var.get().strip())
            self._auto_target = True

    def _log(self, msg: str) -> None:
        def _append() -> None:
            self.log_text.insert(tk.END, msg + "\n")
            self.log_text.see(tk.END)

        self._ui_queue.put(_append)

    def _auth_log(self, message: str) -> None:
        if "devicelogin" in message.lower() or "enter code" in message.lower():
            self._ui_queue.put(lambda: messagebox.showinfo("Microsoft sign-in", message, parent=self.owner))
        else:
            self._log(message)

    def _update_progress_ui(
        self,
        phase: str,
        step_pct: float,
        current: int,
        goal: int,
        detail: str = "",
        chunks_done: int = 0,
        chunks_total: int = 0,
    ) -> None:
        labels = {
            "preflight": "Checking connections and tools…",
            "backup": "Step 1 of 2 — Backing up database…",
            "restore": "Step 2 of 2 — Loading into Azure…",
            "done": "Migration complete.",
        }
        phase_text = labels.get(phase, phase)
        if detail:
            self.phase_var.set(phase_text)
            self.activity_var.set(detail)
        else:
            self.phase_var.set(phase_text)
        step_pct = max(0.0, min(100.0, step_pct))
        if phase == "backup":
            overall = step_pct * 0.5
        elif phase == "restore":
            overall = 50.0 + step_pct * 0.5
        elif phase == "done":
            overall = 100.0
        else:
            overall = min(5.0, step_pct)

        self.step_progress["value"] = step_pct
        self.overall_progress["value"] = overall
        self.overall_pct_var.set(f"Overall: {overall:.0f}%")
        if phase in ("backup", "restore"):
            name = "Backup" if phase == "backup" else "Restore"
            if goal > 0:
                self.step_pct_var.set(f"{name}: {step_pct:.0f}%  ({_fmt_bytes(current)} of ~{_fmt_bytes(goal)})")
            else:
                self.step_pct_var.set(f"{name}: {_fmt_bytes(current)} copied so far")
        elif phase == "done":
            self.step_pct_var.set("Restore: 100%")
        else:
            self.step_pct_var.set("")

        if phase == "restore" and chunks_total > 0:
            self.chunks_var.set(f"Load chunks: {chunks_done} / {chunks_total} executed")
        elif phase == "restore":
            self.chunks_var.set("")
        elif phase == "done" and chunks_total > 0:
            self.chunks_var.set(f"Load chunks: {chunks_done} / {chunks_total} executed")
        else:
            self.chunks_var.set("")

        if phase == "backup":
            if current > 0:
                self.disk_var.set(f"Backup file on disk: {_fmt_bytes(current)}")
            elif goal > 0:
                self.disk_var.set(f"Target backup size (estimate): ~{_fmt_bytes(goal)}")
        elif phase == "restore":
            if current > 0:
                self.disk_var.set(f"Restore processed (approx.): {_fmt_bytes(current)}")
            elif goal > 0:
                self.disk_var.set(f"Expected load size: ~{_fmt_bytes(goal)}")
        elif phase == "done":
            self.disk_var.set(f"Finished — about {_fmt_bytes(current or goal)} on target")
            self.activity_var.set(detail or "All steps completed successfully.")

        if hasattr(self.main_window, "update_status"):
            self.main_window.update_status(f"{labels.get(phase, phase)} {overall:.0f}%")

    def _migration_progress(
        self,
        phase: str,
        pct: float,
        current: int,
        goal: int,
        detail: str = "",
        chunks_done: int = 0,
        chunks_total: int = 0,
    ) -> None:
        def ui() -> None:
            self._update_progress_ui(
                phase, pct, current, goal, detail, chunks_done, chunks_total
            )

        self._ui_queue.put(ui)

    def _reset_progress_ui(self) -> None:
        self.phase_var.set("Starting…")
        self.overall_progress["value"] = 0
        self.step_progress["value"] = 0
        self.overall_pct_var.set("Overall: 0%")
        self.step_pct_var.set("")
        self.chunks_var.set("")
        self.disk_var.set("")
        self.activity_var.set("")

    def _set_busy(self, busy: bool) -> None:
        self._busy = busy
        self.start_btn.configure(state=tk.DISABLED if busy else tk.NORMAL)
        self.install_tools_btn.configure(state=tk.DISABLED if busy else tk.NORMAL)
        self.cancel_btn.configure(state=tk.NORMAL if busy else tk.DISABLED)
        self.source_widget.set_connection_fields_locked(busy)
        self.target_widget.set_connection_fields_locked(busy)

    def _refresh_tool_status(self) -> None:
        prepare_mydumper_env()
        line, detail, can_migrate = migration_tools_ui_status()
        self.tool_status_var.set(line)
        if can_migrate:
            self.install_tools_btn.configure(text="Update tools")
        else:
            self.install_tools_btn.configure(text="Set up tools")

    def _ensure_engine_or_prompt(self) -> bool:
        if migration_engine_ready():
            return True
        if messagebox.askyesno(
            "Setup required",
            install_instructions() + "\n\nInstall migration tools now?",
            parent=self.owner,
        ):
            self._download_tools()
        return False

    def _download_tools(self) -> None:
        if self._busy or self._installing:
            return
        self._installing = True
        self.start_btn.configure(state=tk.DISABLED)
        self.install_tools_btn.configure(state=tk.DISABLED)
        self.tool_status_var.set("Installing migration tools…")

        def finish(ok, msg):
            self._installing = False
            self.start_btn.configure(state=tk.NORMAL)
            self.install_tools_btn.configure(state=tk.NORMAL)
            self._refresh_tool_status()
            if ok and migration_engine_ready():
                messagebox.showinfo("Set up tools", "Migration tools are ready. You can start migration.", parent=self.owner)
            else:
                messagebox.showwarning("Set up tools", msg, parent=self.owner)

        def work() -> None:
            self._log("Installing migration components…")
            try:
                ok, msg = run_download_scripts(allow_partial_mydumper=True, log=self._log)
            except Exception as exc:
                ok, msg = False, str(exc)
            self._log(msg)
            self._ui_queue.put(lambda: finish(ok, msg))

        threading.Thread(target=work, daemon=True).start()

    def _browse_work_dir(self) -> None:
        path = filedialog.askdirectory(title="Folder for backup files", parent=self.owner)
        if path:
            self.work_dir_var.set(path)

    def _parse_port(self, raw: str, db_type: str) -> int:
        text = (raw or "").strip()
        if not text:
            return default_port_for_db_type(db_type)
        try:
            value = int(text)
            return value if 1 <= value <= 65535 else 0
        except ValueError:
            return 0

    def _source_endpoint(self) -> MysqlEndpoint:
        return MysqlEndpoint(
            host=(self.src_server_var.get() or "").strip(),
            port=self._parse_port(self.src_port_var.get(), self.src_db_type_var.get()),
            user=(self.src_user_var.get() or "").strip(),
            password=self.src_password_var.get() or "",
            database=(self.src_db_var.get() or "").strip(),
            use_ssl=bool(self.src_ssl_var.get()),
            auth=(self.src_auth_var.get() or "sql").strip().lower(),
            entra_login=self.source_widget.mysql_login_var.get().strip() if self.src_auth_var.get() in MYSQL_ENTRA_AUTHS else "",
        )

    def _target_endpoint(self) -> MysqlEndpoint:
        return MysqlEndpoint(
            host=(self.dest_server_var.get() or "").strip(),
            port=self._parse_port(self.dest_port_var.get(), self.dest_db_type_var.get()),
            user=(self.dest_user_var.get() or "").strip(),
            password=self.dest_password_var.get() or "",
            database=(self.dest_db_var.get() or "").strip(),
            use_ssl=bool(self.dest_ssl_var.get()),
            auth=(self.dest_auth_var.get() or "entra_mfa").strip().lower(),
            entra_login=self.target_widget.mysql_login_var.get().strip() if self.dest_auth_var.get() in MYSQL_ENTRA_AUTHS else "",
        )

    def _migration_options(self) -> MydumperOptions:
        try:
            threads = int(self.threads_var.get())
        except (tk.TclError, ValueError):
            threads = 8
        return MydumperOptions(
            threads=threads,
            compress=True,
            less_locking=True,
            routines=True,
            triggers=True,
            events=False,
        )

    def _validate_source(self) -> Optional[str]:
        return self._validate_endpoint(self._source_endpoint(), "source")

    def _validate_target(self) -> Optional[str]:
        return self._validate_endpoint(self._target_endpoint(), "target")

    @staticmethod
    def _validate_endpoint(ep: MysqlEndpoint, side: str) -> Optional[str]:
        if not ep.host or not ep.database:
            return f"Enter the {side} server and database."
        if not ep.port:
            return f"Enter a {side} port from 1 to 65535."
        if ep.auth in ("entra_mfa", "device_code") and "@" not in ep.user:
            return f"Enter your {side} work email (UPN) to sign in."
        if ep.auth == "sql" and not ep.user:
            return f"Enter the {side} user name."
        if ep.auth == "azure_cli" and not ep.user:
            return f"Click Sign in & list on the {side} to select your Azure CLI account."
        return None

    def _run_in_thread(self, worker: Callable[[], None]) -> None:
        if self._busy:
            return
        self._cancel.clear()
        self._set_busy(True)
        self._reset_progress_ui()

        def _wrap() -> None:
            try:
                worker()
            except Exception as e:
                self._log(f"ERROR: {e}")

                def failed(message=str(e)):
                    self.phase_var.set("Migration stopped — see technical log.")
                    messagebox.showerror("Migration", message, parent=self.owner)

                self._ui_queue.put(failed)
            finally:
                self._ui_queue.put(lambda: self._set_busy(False))

        threading.Thread(target=_wrap, daemon=True).start()

    def _request_cancel(self) -> None:
        self._cancel.set()
        self.phase_var.set("Cancelling…")

    def _sync_target_to_shared_connection(self, target) -> None:
        """Other tabs use shared vars — keep them aligned after a working mydumper target."""
        auth = (target.auth or "entra_mfa").strip().lower()
        user = (target.user or "").strip()
        mw = self.main_window
        mw.shared_dest_server.set((target.host or "").strip())
        mw.shared_dest_db.set((target.database or "").strip())
        mw.shared_dest_auth.set(auth)
        mw.shared_dest_user.set(user)
        mw.shared_dest_db_type.set("mysql")
        mw.shared_dest_port.set(str(target.port))

    def _run_full(self) -> None:
        if self.source_widget._mysql_loading or self.target_widget._mysql_loading:
            messagebox.showinfo("Start migration", "Wait for database refresh to finish.", parent=self.owner)
            return
        err = self._validate_source() or self._validate_target()
        if err:
            messagebox.showwarning("Start migration", err, parent=self.owner)
            return
        if not self._ensure_engine_or_prompt():
            return
        source = self._source_endpoint()
        target = self._target_endpoint()
        if (source.host.casefold(), source.port, source.database.casefold()) == (
            target.host.casefold(), target.port, target.database.casefold()
        ):
            messagebox.showwarning("Start migration", "Choose a different target database.", parent=self.owner)
            return
        if not messagebox.askyesno(
            "Confirm migration",
            "Data will be copied using these connections:\n\n"
            f"Source server:  {source.host}:{source.port}\n"
            f"Source database:  {source.database}\n\n"
            f"Target server:  {target.host}:{target.port}\n"
            f"Target database:  {target.database}\n\n"
            "Continue?",
            parent=self.owner,
        ):
            return
        opts = self._migration_options()
        work_dir = Path((self.work_dir_var.get() or "").strip() or ".")

        def work() -> None:
            self._log("Running preflight…")
            ok, lines = preflight(source, target, opts, test_target=True, log=self._auth_log)
            for line in lines:
                self._log(line)
            if not ok:
                failures = [line for line in lines if "FAIL" in line or "MISSING" in line]
                raise RuntimeError("Preflight failed:\n" + "\n".join(failures or lines))
            if self._cancel.is_set():
                raise RuntimeError("Cancelled before backup.")
            out = run_full_migration(
                source,
                target,
                work_dir,
                opts,
                self._log,
                cancel=self._cancel,
                progress_callback=self._migration_progress,
            )
            def complete():
                self.dump_dir_var.set(str(out))
                self._sync_target_to_shared_connection(target)
                messagebox.showinfo(
                    "Migration complete",
                    "Your database has been copied to Azure MySQL.\n\n"
                    f"Target: `{target.database}` on {target.host}\n\n"
                    "In Data Validation, use the same target server and database name to verify.",
                    parent=self.owner,
                )

            self._ui_queue.put(complete)

        self._run_in_thread(work)