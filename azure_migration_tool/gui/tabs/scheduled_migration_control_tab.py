# Author: Satish Chauhan
"""Tools > Scheduled Migration Control Panel — daily remigration via Task Scheduler."""

from __future__ import annotations

import os
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any, Dict, List

try:
    from gui.utils.scheduled_migration import (
        append_log,
        apply_panel_defaults_to_rows,
        load_config,
        log_path,
        default_schedule_from_config,
        ensure_row_schedule,
        merge_rows_unique,
        register_windows_tasks,
        resolve_worker_launcher,
        run_scheduled_migration,
        save_config,
        schedule_is_registered,
        schedule_summary,
        row_log_name,
        unregister_windows_tasks,
        windows_tasks_status,
    )
except ImportError:
    from azure_migration_tool.gui.utils.scheduled_migration import (
        append_log,
        apply_panel_defaults_to_rows,
        default_schedule_from_config,
        ensure_row_schedule,
        load_config,
        log_path,
        merge_rows_unique,
        register_windows_tasks,
        resolve_worker_launcher,
        run_scheduled_migration,
        save_config,
        schedule_is_registered,
        schedule_summary,
        row_log_name,
        unregister_windows_tasks,
        windows_tasks_status,
    )

try:
    from gui.utils.excel_utils import read_bulk_config_spreadsheet
except ImportError:
    from azure_migration_tool.gui.utils.excel_utils import read_bulk_config_spreadsheet

_REQUIRED_IMPORT = ["src_server", "src_db", "dest_server"]


class ScheduledMigrationControlTab:
    def __init__(self, parent: tk.Widget, main_window: Any) -> None:
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self._cfg: Dict[str, Any] = {}
        self._run_busy = False
        self._run_poll_after_id: str | None = None
        self._create_widgets()
        self.refresh()

    def set_project_path(self, project_path: str | None) -> None:
        if project_path:
            self._cfg = load_config()
            self._cfg["project_path"] = project_path
            save_config(self._cfg)
            self.refresh()

    def _blob_defaults(self) -> Dict[str, str]:
        mw = self.main_window
        return {
            "blob_auth_mode": (mw.shared_blob_auth_mode.get() or "connection_string").strip(),
            "blob_connection_string": (mw.shared_blob_connection_string.get() or "").strip(),
            "blob_account_url": (mw.shared_blob_account_url.get() or "").strip(),
            "blob_container": (mw.shared_blob_container.get() or "").strip(),
        }

    def _create_widgets(self) -> None:
        shell = ttk.Frame(self.frame)
        shell.pack(fill=tk.BOTH, expand=True)

        hdr = ttk.Frame(shell)
        hdr.pack(fill=tk.X, padx=8, pady=(8, 6))
        tk.Label(
            hdr,
            text="Scheduled Migration Control Panel",
            font=("Arial", 12, "bold"),
        ).pack(side=tk.LEFT)
        self.status_var = tk.StringVar(value="")
        tk.Label(hdr, textvariable=self.status_var, fg="gray").pack(side=tk.RIGHT)

        opts = ttk.LabelFrame(
            shell,
            text="Panel schedule — applied to all non-customized rows when you Register",
        )
        opts.pack(fill=tk.X, padx=8, pady=4)
        self.master_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            opts,
            text="Enable scheduled remigration (master switch — Task Scheduler checks this)",
            variable=self.master_var,
            command=self._save_options,
        ).pack(anchor=tk.W, padx=8, pady=4)
        row1 = ttk.Frame(opts)
        row1.pack(fill=tk.X, padx=8, pady=2)
        ttk.Label(row1, text="Frequency:").pack(side=tk.LEFT)
        self.freq_var = tk.StringVar(value="daily")
        freq_cb = ttk.Combobox(
            row1,
            textvariable=self.freq_var,
            values=("hourly", "daily", "weekly"),
            state="readonly",
            width=10,
        )
        freq_cb.pack(side=tk.LEFT, padx=4)
        freq_cb.bind("<<ComboboxSelected>>", lambda _e: (self._on_frequency_change(), self._save_options()))
        self.weekly_day_var = tk.StringVar(value="MON")
        self.weekly_day_label = ttk.Label(row1, text="Weekday:")
        self.weekly_day_cb = ttk.Combobox(
            row1,
            textvariable=self.weekly_day_var,
            values=("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"),
            state="readonly",
            width=6,
        )
        self.time_label = ttk.Label(row1, text="Run time (24h):")
        self.time_label.pack(side=tk.LEFT, padx=(8, 0))
        self.time_var = tk.StringVar(value="02:00")
        ttk.Entry(row1, textvariable=self.time_var, width=8).pack(side=tk.LEFT, padx=6)
        logon_row = ttk.Frame(opts)
        logon_row.pack(fill=tk.X, padx=8, pady=2)
        self.logon_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(
            logon_row,
            text="At Windows sign-in, run all enabled rows once (skip rows that already ran recently)",
            variable=self.logon_var,
            command=self._save_options,
        ).pack(side=tk.LEFT)
        self.drop_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            opts,
            text="Allow dropping existing target databases on each run (required for repeat migrations)",
            variable=self.drop_var,
            command=self._save_options,
        ).pack(anchor=tk.W, padx=8, pady=(0, 6))

        reg_box = ttk.LabelFrame(shell, text="Windows schedule")
        reg_box.pack(fill=tk.X, padx=8, pady=4)
        self.reg_state_var = tk.StringVar(value="Not registered")
        self.reg_state_label = tk.Label(
            reg_box,
            textvariable=self.reg_state_var,
            font=("Arial", 10, "bold"),
            fg="#666666",
            anchor=tk.W,
            justify=tk.LEFT,
            wraplength=900,
        )
        self.reg_state_label.pack(fill=tk.X, padx=8, pady=(6, 2))
        self.reg_detail_var = tk.StringVar(value="")
        tk.Label(
            reg_box,
            textvariable=self.reg_detail_var,
            fg="gray",
            anchor=tk.W,
            justify=tk.LEFT,
            wraplength=900,
        ).pack(fill=tk.X, padx=8, pady=(0, 6))

        task_row = ttk.Frame(reg_box)
        task_row.pack(fill=tk.X, padx=8, pady=(0, 8))
        self.task_toggle_btn = ttk.Button(
            task_row,
            text="Register Windows tasks",
            command=self._toggle_windows_tasks,
            width=28,
        )
        self.task_toggle_btn.pack(side=tk.LEFT, padx=2)
        self.run_now_btn = ttk.Button(task_row, text="Run now", command=self._run_now)
        self.run_now_btn.pack(side=tk.LEFT, padx=8)
        ttk.Button(task_row, text="Open log file", command=self._open_log).pack(side=tk.LEFT, padx=2)
        ttk.Button(task_row, text="AgentOps history", command=self._open_agent_ops).pack(
            side=tk.LEFT, padx=2
        )

        self.last_run_var = tk.StringVar(value="")
        self._last_run_label = tk.Label(
            shell,
            textvariable=self.last_run_var,
            anchor=tk.W,
            wraplength=900,
            fg="#555555",
        )
        self._last_run_label.pack(anchor=tk.W, padx=10, pady=(0, 2))
        _, disp = resolve_worker_launcher()
        ttk.Label(
            shell,
            text=f"Headless command: {disp}",
            foreground="gray",
            wraplength=900,
        ).pack(anchor=tk.W, padx=10, pady=(0, 4))

        db_btns = ttk.Frame(shell)
        db_btns.pack(fill=tk.X, padx=8, pady=4)
        ttk.Button(db_btns, text="Import rows…", command=self._import_rows).pack(side=tk.LEFT, padx=2)
        ttk.Button(db_btns, text="Edit schedule…", command=self._edit_row_schedule).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(db_btns, text="Apply panel to selected", command=self._apply_defaults).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(db_btns, text="Apply panel to all rows", command=self._apply_defaults_all).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(db_btns, text="Remove selected", command=self._remove_selected).pack(
            side=tk.LEFT, padx=2
        )
        ttk.Button(db_btns, text="Clear all rows", command=self._clear_rows).pack(side=tk.LEFT, padx=2)

        table_frame = ttk.Frame(shell)
        table_frame.pack(fill=tk.BOTH, expand=True, padx=8, pady=4)
        cols = ("label", "src", "dest", "schedule", "last")
        self.tree = ttk.Treeview(table_frame, columns=cols, show="headings", height=10)
        for c, h, w in (
            ("label", "Label", 120),
            ("src", "Source", 180),
            ("dest", "Destination", 180),
            ("schedule", "Schedule", 120),
            ("last", "Last run", 100),
        ):
            self.tree.heading(c, text=h)
            self.tree.column(c, width=w, stretch=True)
        vsb = ttk.Scrollbar(table_frame, orient=tk.VERTICAL, command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        vsb.pack(side=tk.RIGHT, fill=tk.Y)

        ttk.Label(shell, text="Recent log:", foreground="gray").pack(anchor=tk.W, padx=10)
        self.log_text = scrolledtext.ScrolledText(shell, height=8, wrap=tk.WORD, state=tk.DISABLED)
        self.log_text.pack(fill=tk.BOTH, expand=True, padx=8, pady=(0, 8))
        self._on_frequency_change()

    def _on_frequency_change(self) -> None:
        freq = (self.freq_var.get() or "daily").strip().lower()
        if freq == "weekly":
            if self.weekly_day_label.winfo_manager() != "pack":
                self.weekly_day_label.pack(side=tk.LEFT, padx=(8, 0), before=self.time_label)
            if self.weekly_day_cb.winfo_manager() != "pack":
                self.weekly_day_cb.pack(side=tk.LEFT, padx=4, before=self.time_label)
        else:
            if self.weekly_day_label.winfo_manager() == "pack":
                self.weekly_day_label.pack_forget()
            if self.weekly_day_cb.winfo_manager() == "pack":
                self.weekly_day_cb.pack_forget()
        if freq == "hourly":
            self.time_label.config(text="Anchor time (24h, then hourly):")
        elif freq == "weekly":
            self.time_label.config(text="Time on weekday (24h):")
        else:
            self.time_label.config(text="Run time each day (24h):")

    def _save_options(self) -> None:
        self._cfg = load_config()
        self._cfg["master_enabled"] = bool(self.master_var.get())
        freq = (self.freq_var.get() or "daily").strip().lower()
        day = (self.weekly_day_var.get() or "MON").strip().upper()
        t = (self.time_var.get() or "02:00").strip()
        self._cfg["default_schedule_frequency"] = freq
        self._cfg["default_weekly_day"] = day
        self._cfg["default_schedule_time"] = t
        self._cfg["schedule_frequency"] = freq
        self._cfg["weekly_day"] = day
        self._cfg["daily_time"] = t
        self._cfg["run_at_logon"] = bool(self.logon_var.get())
        self._cfg["allow_drop_existing"] = bool(self.drop_var.get())
        self._cfg["blob_defaults"] = self._blob_defaults()
        pp = getattr(self.main_window, "_project_path", None)
        if pp:
            self._cfg["project_path"] = pp
        save_config(self._cfg)
        self._update_status_line()

    def refresh(self) -> None:
        self._cfg = load_config()
        self.master_var.set(bool(self._cfg.get("master_enabled")))
        self.freq_var.set(str(self._cfg.get("schedule_frequency") or "daily"))
        self.weekly_day_var.set(str(self._cfg.get("weekly_day") or "MON"))
        self.time_var.set(str(self._cfg.get("daily_time") or "02:00"))
        self._on_frequency_change()
        self.logon_var.set(bool(self._cfg.get("run_at_logon", True)))
        self.drop_var.set(bool(self._cfg.get("allow_drop_existing")))
        for iid in self.tree.get_children():
            self.tree.delete(iid)
        for idx, row in enumerate(self._cfg.get("rows") or []):
            label = row_log_name(row)
            src = f"{row.get('src_server', '')}/{row.get('src_db', '')}"
            dest = f"{row.get('dest_server', '')}/{row.get('dest_db', '')}"
            sched = schedule_summary(row)
            last = (row.get("last_run_status") or "-").upper()
            if row.get("last_run_utc"):
                last = f"{last}"
            self.tree.insert(
                "",
                tk.END,
                iid=str(idx),
                values=(label, src, dest, sched, last),
            )
        self._update_status_line()
        self._load_log_tail()

    def _update_status_line(self) -> None:
        n = len(self._cfg.get("rows") or [])
        self.status_var.set(f"{n} database row(s) · each row has its own schedule column")

        registered = schedule_is_registered()
        if registered:
            at = (self._cfg.get("tasks_registered_utc") or "").strip() or "unknown time"
            self.reg_state_var.set(f"REGISTERED (since {at})")
            self.reg_state_label.config(fg="#0a7a0a")
            self.task_toggle_btn.config(text="Unregister Windows tasks")
        else:
            self.reg_state_var.set("NOT REGISTERED")
            self.reg_state_label.config(fg="#a03030")
            self.task_toggle_btn.config(text="Register Windows tasks")
        detail = (self._cfg.get("tasks_registered_detail") or "").strip()
        ts = windows_tasks_status()
        ok_n = int(ts.get("row_tasks_ok") or 0)
        exp_n = int(ts.get("row_tasks_expected") or 0)
        if registered and exp_n:
            detail = f"{ok_n}/{exp_n} row task(s) in Windows Scheduler."
            if ts.get("logon"):
                detail += " Sign-in startup active."
        elif registered and not detail:
            detail = "Tasks registered."
        elif not registered:
            detail = "Click Register to create the Task Scheduler job and optional sign-in startup."
        self.reg_detail_var.set(detail)

        last = (self._cfg.get("last_run_utc") or "").strip() or "never"
        st = (self._cfg.get("last_run_status") or "").strip().lower() or "unknown"
        trig = (self._cfg.get("last_run_trigger") or "").strip() or "—"
        if st == "success":
            st_display = "PASSED"
            st_color = "#0a7a0a"
        elif st == "failed":
            st_display = "FAILED"
            st_color = "#a03030"
        else:
            st_display = st.upper()
            st_color = "#555555"
        self.last_run_var.set(f"Last migration run: {st_display} at {last} (trigger: {trig})")
        if hasattr(self, "_last_run_label"):
            self._last_run_label.config(fg=st_color)

    def _open_agent_ops(self) -> None:
        mw = self.main_window
        if hasattr(mw, "_open_agent_ops_dashboard"):
            mw._open_agent_ops_dashboard(auto_refresh=True)
        else:
            messagebox.showinfo(
                "AgentOps",
                "Open Tools > AgentOps - Run history from the main window.",
            )

    def _load_log_tail(self) -> None:
        path = log_path()
        text = ""
        if path.is_file():
            try:
                lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
                text = "\n".join(lines[-40:])
            except OSError:
                text = "(could not read log)"
        self.log_text.config(state=tk.NORMAL)
        self.log_text.delete("1.0", tk.END)
        self.log_text.insert(tk.END, text)
        self.log_text.config(state=tk.DISABLED)

    def _persist_rows(self, rows: List[Dict[str, Any]]) -> None:
        self._cfg = load_config()
        self._cfg["rows"] = rows
        self._cfg["blob_defaults"] = self._blob_defaults()
        save_config(self._cfg)
        self.refresh()

    def _import_rows(self) -> None:
        path = filedialog.askopenfilename(
            title="Import prerequisite rows",
            filetypes=[("Spreadsheets", "*.xlsx *.csv"), ("All", "*.*")],
        )
        if not path:
            return
        try:
            new_rows = read_bulk_config_spreadsheet(path, _REQUIRED_IMPORT)
        except Exception as ex:
            messagebox.showerror("Import", str(ex))
            return
        merged = merge_rows_unique(self._cfg.get("rows") or [], new_rows)
        self._persist_rows(merged)

    def _remove_selected(self) -> None:
        sel = [int(i) for i in self.tree.selection()]
        if not sel:
            return
        rows = list(self._cfg.get("rows") or [])
        for idx in sorted(sel, reverse=True):
            if 0 <= idx < len(rows):
                rows.pop(idx)
        self._persist_rows(rows)

    def _clear_rows(self) -> None:
        if not messagebox.askyesno("Clear", "Remove all scheduled database rows?"):
            return
        self._persist_rows([])

    def _apply_defaults(self) -> None:
        sel = [int(i) for i in self.tree.selection()]
        if not sel:
            messagebox.showinfo("Defaults", "Select one or more rows.")
            return
        self._save_options()
        defaults = default_schedule_from_config(load_config())
        rows = list(self._cfg.get("rows") or [])
        for idx in sel:
            if 0 <= idx < len(rows):
                sid = rows[idx].get("schedule_id")
                rows[idx] = ensure_row_schedule(dict(rows[idx]), defaults)
                rows[idx]["schedule_customized"] = False
                rows[idx].pop("schedule_registered_time", None)
                rows[idx].pop("schedule_registered_frequency", None)
                if sid:
                    rows[idx]["schedule_id"] = sid
        self._persist_rows(rows)

    def _apply_defaults_all(self) -> None:
        self._save_options()
        cfg = load_config()
        n = apply_panel_defaults_to_rows(cfg, all_rows=True)
        save_config(cfg)
        self.refresh()
        messagebox.showinfo("Schedule", f"Applied panel schedule to {n} enabled row(s).")

    def _edit_row_schedule(self) -> None:
        sel = list(self.tree.selection())
        if len(sel) != 1:
            messagebox.showinfo("Schedule", "Select exactly one row to edit.")
            return
        idx = int(sel[0])
        rows = list(self._cfg.get("rows") or [])
        if idx < 0 or idx >= len(rows):
            return
        row = dict(rows[idx])
        dlg = tk.Toplevel(self.frame)
        dlg.title("Row schedule")
        dlg.transient(self.frame.winfo_toplevel())
        dlg.grab_set()
        body = ttk.Frame(dlg, padding=10)
        body.pack(fill=tk.BOTH, expand=True)
        ttk.Label(body, text=row_log_name(row), font=("Arial", 10, "bold")).pack(anchor=tk.W, pady=(0, 8))
        en_var = tk.BooleanVar(value=bool(row.get("schedule_enabled", True)))
        ttk.Checkbutton(body, text="Schedule enabled for this row", variable=en_var).pack(anchor=tk.W)
        fr = ttk.Frame(body)
        fr.pack(fill=tk.X, pady=8)
        ttk.Label(fr, text="Frequency:").grid(row=0, column=0, sticky=tk.W)
        e_freq = tk.StringVar(value=str(row.get("schedule_frequency") or "daily"))
        freq_cb = ttk.Combobox(
            fr,
            textvariable=e_freq,
            values=("hourly", "daily", "weekly"),
            state="readonly",
            width=10,
        )
        freq_cb.grid(row=0, column=1, padx=6, sticky=tk.W)
        day_lbl = ttk.Label(fr, text="Weekday (weekly only):")
        e_day = tk.StringVar(value=str(row.get("schedule_weekly_day") or "MON"))
        day_cb = ttk.Combobox(
            fr,
            textvariable=e_day,
            values=("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"),
            state="readonly",
            width=10,
        )
        time_lbl = ttk.Label(fr, text="Run time (24h HH:MM):")
        e_time = tk.StringVar(value=str(row.get("schedule_time") or "02:00"))
        time_ent = ttk.Entry(fr, textvariable=e_time, width=12)
        time_lbl.grid(row=2, column=0, sticky=tk.W, pady=4)
        time_ent.grid(row=2, column=1, padx=6, pady=4, sticky=tk.W)

        def _sync_row_schedule_fields(_event: object = None) -> None:
            freq = (e_freq.get() or "daily").strip().lower()
            if freq == "weekly":
                day_lbl.grid(row=1, column=0, sticky=tk.W, pady=4)
                day_cb.grid(row=1, column=1, padx=6, pady=4, sticky=tk.W)
                time_lbl.config(text="Run time on that weekday (HH:MM):")
            else:
                day_lbl.grid_remove()
                day_cb.grid_remove()
                if freq == "hourly":
                    time_lbl.config(text="Anchor time (HH:MM, then every hour):")
                else:
                    time_lbl.config(text="Run time each day (24h HH:MM):")

        freq_cb.bind("<<ComboboxSelected>>", _sync_row_schedule_fields)
        _sync_row_schedule_fields()
        note = ttk.Label(
            body,
            text="Re-register Windows tasks after changing schedules.",
            foreground="gray",
        )
        note.pack(anchor=tk.W, pady=(4, 8))

        def _save() -> None:
            row["schedule_enabled"] = bool(en_var.get())
            row["schedule_frequency"] = (e_freq.get() or "daily").strip().lower()
            row["schedule_weekly_day"] = (e_day.get() or "MON").strip().upper()
            row["schedule_time"] = (e_time.get() or "02:00").strip()
            row["schedule_customized"] = True
            row.pop("schedule_registered_time", None)
            row.pop("schedule_registered_frequency", None)
            sid = row.get("schedule_id") or rows[idx].get("schedule_id")
            rows[idx] = ensure_row_schedule(row)
            if sid:
                rows[idx]["schedule_id"] = sid
            self._persist_rows(rows)
            dlg.destroy()

        btns = ttk.Frame(body)
        btns.pack(fill=tk.X)
        ttk.Button(btns, text="Save", command=_save).pack(side=tk.RIGHT, padx=4)
        ttk.Button(btns, text="Cancel", command=dlg.destroy).pack(side=tk.RIGHT)
        dlg.wait_window()

    def _toggle_windows_tasks(self) -> None:
        if schedule_is_registered():
            self._unregister_tasks()
            return
        self._register_tasks()

    def _register_tasks(self) -> None:
        try:
            self._save_options()
            cfg = load_config()
            if not cfg.get("rows"):
                messagebox.showwarning(
                    "Register",
                    "Add at least one database row before registering Windows tasks.",
                )
                return
            if not cfg.get("master_enabled"):
                if not messagebox.askyesno(
                    "Register",
                    "Master switch is off — scheduled runs will no-op until you enable it.\n\n"
                    "Register tasks anyway?",
                ):
                    return
            ok, msg = register_windows_tasks()
            if ok:
                self.refresh()
                messagebox.showinfo(
                    "Registered",
                    f"{msg}\n\nStatus at top of this panel shows REGISTERED with timestamp.",
                )
            else:
                messagebox.showerror("Register failed", msg)
        except Exception as ex:
            messagebox.showerror("Register failed", str(ex))
        self.refresh()

    def _unregister_tasks(self) -> None:
        if not messagebox.askyesno("Unregister", "Remove Windows schedule and sign-in startup?"):
            return
        ok, msg = unregister_windows_tasks()
        if ok:
            messagebox.showinfo("Unregistered", msg)
        else:
            messagebox.showerror("Unregister failed", msg)
        self.refresh()

    def _set_run_busy(self, busy: bool) -> None:
        self._run_busy = busy
        state = tk.DISABLED if busy else tk.NORMAL
        self.run_now_btn.config(state=state)
        self.task_toggle_btn.config(state=state)
        if busy:
            self.status_var.set("Migration running in background — see Recent log below.")
            self._schedule_log_poll()
        else:
            self._cancel_log_poll()

    def _schedule_log_poll(self) -> None:
        self._cancel_log_poll()
        self._load_log_tail()
        self._run_poll_after_id = self.frame.after(1500, self._schedule_log_poll)

    def _cancel_log_poll(self) -> None:
        if self._run_poll_after_id is not None:
            try:
                self.frame.after_cancel(self._run_poll_after_id)
            except tk.TclError:
                pass
            self._run_poll_after_id = None

    def _run_now(self) -> None:
        if self._run_busy:
            return
        self._save_options()
        append_log("Manual run requested from control panel.")
        sel = [int(i) for i in self.tree.selection()]
        rows = list(self._cfg.get("rows") or [])

        def work() -> tuple[int, str]:
            try:
                if sel:
                    sids = [
                        (rows[idx].get("schedule_id") or "").strip()
                        for idx in sel
                        if 0 <= idx < len(rows)
                    ]
                    sids = [s for s in sids if s]
                    if not sids:
                        return 1, "Selected rows have no schedule id."
                    code = int(run_scheduled_migration(trigger="manual", schedule_ids=sids))
                else:
                    code = int(run_scheduled_migration(trigger="manual"))
                return code, ""
            except Exception as ex:
                return 2, str(ex)

        def done(result: tuple[int, str]) -> None:
            code, err = result
            self._set_run_busy(False)
            self.refresh()
            if err:
                messagebox.showerror("Run", err)
            elif code == 0:
                messagebox.showinfo("Run", "Scheduled migration finished. See log for details.")
            else:
                messagebox.showwarning("Run", "Run finished with failures. See log.")

        self._set_run_busy(True)

        def thread_main() -> None:
            result = work()
            self.frame.after(0, lambda: done(result))

        threading.Thread(target=thread_main, name="amt-scheduled-run", daemon=True).start()

    def _open_log(self) -> None:
        path = log_path()
        if not path.is_file():
            path.write_text("", encoding="utf-8")
        try:
            os.startfile(str(path))  # type: ignore[attr-defined]
        except OSError:
            messagebox.showinfo("Log", str(path))