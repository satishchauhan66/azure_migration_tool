# -*- coding: utf-8 -*-
"""
Azure SQL Managed Instance — point-in-time restore to another MI (ARM), with async polling.

Subscription / resource group / MI / database are picked from Azure ARM list APIs (searchable entry + suggestion list).
"""

from __future__ import annotations

import threading
import tkinter as tk
from tkinter import ttk, messagebox, scrolledtext
from pathlib import Path
import sys
from typing import Any, Callable, Dict, List, Optional, Tuple

parent_dir = Path(__file__).parent.parent.parent.parent
sys.path.insert(0, str(parent_dir))

from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll

try:
    from gui.widgets.searchable_picker import SearchablePicker as _ArmPicker
except ImportError:
    from azure_migration_tool.gui.widgets.searchable_picker import SearchablePicker as _ArmPicker

try:
    from src.azure_mgmt.mi_managed_database_copy import run_managed_database_copy
    from src.azure_mgmt.mi_pitr_restore import (
        delete_managed_database,
        get_managed_instance_fqdn,
        get_managed_instance_location,
        managed_database_exists,
        pitr_staging_database_name,
        rename_managed_user_database_on_instance,
        list_managed_databases,
        list_managed_instances_in_resource_group,
        list_resource_groups,
        list_subscriptions,
        managed_database_id,
        normalize_restore_point_in_time,
        poll_async_operation,
        preflight_point_in_time_restore,
        resolve_restore_point_in_time,
        start_point_in_time_restore,
        AUTO_RESTORE_POINT_KEYWORDS,
    )
except ImportError:
    from azure_migration_tool.src.azure_mgmt.mi_managed_database_copy import run_managed_database_copy
    from azure_migration_tool.src.azure_mgmt.mi_pitr_restore import (
        delete_managed_database,
        get_managed_instance_fqdn,
        get_managed_instance_location,
        managed_database_exists,
        pitr_staging_database_name,
        rename_managed_user_database_on_instance,
        list_managed_databases,
        list_managed_instances_in_resource_group,
        list_resource_groups,
        list_subscriptions,
        managed_database_id,
        normalize_restore_point_in_time,
        poll_async_operation,
        preflight_point_in_time_restore,
        resolve_restore_point_in_time,
        start_point_in_time_restore,
        AUTO_RESTORE_POINT_KEYWORDS,
    )

try:
    from utils.azure_shared_credential import get_shared_azure_credential
except ImportError:
    try:
        from azure_migration_tool.utils.azure_shared_credential import get_shared_azure_credential
    except ImportError:
        get_shared_azure_credential = None  # type: ignore


def _combo_values_from_subscriptions(rows: List[Dict[str, str]]) -> Tuple[str, ...]:
    """Display strings for combobox (same order as rows)."""
    return tuple(f"{r['display_name']}  |  {r['subscription_id']}" for r in rows)


def _mi_instance_label(m: Dict[str, str]) -> str:
    return f"{m['name']}  ({m.get('location') or '?'})"


class MiPitrRestoreTab:
    """Tab: PITR restore managed database to another managed instance via Azure portal–equivalent ARM."""

    def __init__(self, parent, main_window):
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self.project_path = None
        self._busy = False
        # Shared subscription list (same for source & target pickers)
        self._subscriptions: List[Dict[str, str]] = []
        self._src_rgs: List[str] = []
        self._src_mis: List[Dict[str, str]] = []
        self._src_dbs: List[str] = []
        self._tgt_rgs: List[str] = []
        self._tgt_mis: List[Dict[str, str]] = []
        self._tgt_dbs: List[str] = []
        self._create_widgets()
        self.frame.after(600, self._bootstrap_from_session_cache)

    def set_project_path(self, project_path):
        self.project_path = project_path

    def _log(self, msg: str) -> None:
        self.log.insert(tk.END, msg + "\n")
        self.log.see(tk.END)

    def _set_busy(self, busy: bool) -> None:
        self._busy = busy
        btn_state = tk.DISABLED if busy else tk.NORMAL
        cb_state = "disabled" if busy else "normal"
        for w in (self.btn_load_subs, self.btn_restore_pitr, self.btn_restore_copy):
            w.config(state=btn_state)
        for cb in (
            self.src_sub_cb,
            self.src_rg_cb,
            self.src_mi_cb,
            self.src_db_cb,
            self.tgt_sub_cb,
            self.tgt_rg_cb,
            self.tgt_mi_cb,
        ):
            cb.set_picker_state(cb_state)

    def _create_widgets(self) -> None:
        canvas = tk.Canvas(self.frame)
        scrollbar = ttk.Scrollbar(self.frame, orient="vertical", command=canvas.yview)
        scrollable = ttk.Frame(canvas)
        scrollable.bind("<Configure>", lambda e: canvas.configure(scrollregion=canvas.bbox("all")))
        cw = canvas.create_window((0, 0), window=scrollable, anchor="nw")

        def _on_canvas_configure(event):
            canvas.itemconfig(cw, width=event.width)

        canvas.bind("<Configure>", _on_canvas_configure)
        canvas.configure(yscrollcommand=scrollbar.set)
        bind_canvas_vertical_scroll(canvas, scrollable)

        tk.Label(
            scrollable,
            text="MI database — point-in-time restore (cross-instance)",
            font=("Arial", 16, "bold"),
        ).pack(pady=(10, 4))
        tk.Label(
            scrollable,
            text=(
                "Pick subscription → resource group → managed instance → database from Azure (ARM). "
                "Suggestions appear under the field as you type, or open them with the ▾ button. "
                "Choose a row (click or Enter) to confirm. "
                "Use az login first when possible; otherwise a browser sign-in may appear. "
                "New database name on the target is still typed in (it does not exist yet)."
            ),
            fg="gray",
            wraplength=780,
            justify=tk.LEFT,
        ).pack(anchor=tk.W, padx=10)

        top_btn = ttk.Frame(scrollable)
        top_btn.pack(fill=tk.X, padx=10, pady=(8, 4))
        self.btn_load_subs = ttk.Button(
            top_btn,
            text="Sign in to Azure",
            command=self._on_azure_primary_button,
        )
        self.btn_load_subs.pack(side=tk.LEFT)
        self._azure_subs_menu = tk.Menu(self.btn_load_subs, tearoff=0)
        self._azure_subs_menu.add_command(
            label="Load subscriptions from Azure",
            command=self._fetch_and_load_subscriptions,
        )
        self._azure_subs_menu.add_command(label="Refresh sign-in", command=self._azure_refresh_sign_in)
        self.btn_load_subs.bind("<Button-3>", self._on_azure_subs_right_click)
        self.frame.after(0, self._update_azure_subs_button_label)

        src = ttk.LabelFrame(scrollable, text="Source (database to copy from)", padding=10)
        src.pack(fill=tk.X, padx=10, pady=8)
        self.src_sub_cb = _ArmPicker(
            src,
            width_chars=78,
            get_choices=lambda: _combo_values_from_subscriptions(self._subscriptions),
        )
        self.src_rg_cb = _ArmPicker(src, width_chars=78, get_choices=lambda: tuple(self._src_rgs))
        self.src_mi_cb = _ArmPicker(
            src,
            width_chars=78,
            get_choices=lambda: tuple(_mi_instance_label(m) for m in self._src_mis),
        )
        self.src_db_cb = _ArmPicker(
            src,
            width_chars=78,
            get_choices=lambda: tuple(self._filtered_src_dbs()),
        )
        self.src_db_filter_var = tk.StringVar()
        self.src_db_count_var = tk.StringVar(value="")
        self._grid_combo_row(src, 0, "Subscription", self.src_sub_cb)
        self._grid_combo_row(src, 1, "Resource group", self.src_rg_cb)
        self._grid_combo_row(src, 2, "Managed instance", self.src_mi_cb)
        ttk.Label(src, text="Filter databases:").grid(row=3, column=0, sticky=tk.W, padx=4, pady=3)
        db_filter_row = ttk.Frame(src)
        db_filter_row.grid(row=3, column=1, sticky=tk.EW, padx=4, pady=3)
        db_filter_entry = ttk.Entry(db_filter_row, textvariable=self.src_db_filter_var, width=72)
        db_filter_entry.pack(side=tk.LEFT, fill=tk.X, expand=True)
        ttk.Label(db_filter_row, textvariable=self.src_db_count_var).pack(side=tk.LEFT, padx=(8, 0))
        self.src_db_filter_var.trace_add("write", lambda *_: self._on_src_db_filter_changed())
        self._grid_combo_row(src, 4, "Database", self.src_db_cb)
        src.columnconfigure(1, weight=1)
        def _sel(fn):
            def _wrapper(_e):
                fn()
                self.frame.after(200, self._persist_session_cache)

            return _wrapper

        self.src_sub_cb.bind("<<ComboboxSelected>>", _sel(self._on_src_sub_changed))
        self.src_rg_cb.bind("<<ComboboxSelected>>", _sel(self._on_src_rg_changed))
        self.src_mi_cb.bind("<<ComboboxSelected>>", _sel(self._on_src_mi_changed))
        self.src_db_cb.bind("<<ComboboxSelected>>", lambda _e: self.frame.after(200, self._persist_session_cache))

        tgt = ttk.LabelFrame(scrollable, text="Target (new database on destination MI)", padding=10)
        tgt.pack(fill=tk.X, padx=10, pady=8)
        self.tgt_sub_cb = _ArmPicker(
            tgt,
            width_chars=78,
            get_choices=lambda: _combo_values_from_subscriptions(self._subscriptions),
        )
        self.tgt_rg_cb = _ArmPicker(tgt, width_chars=78, get_choices=lambda: tuple(self._tgt_rgs))
        self.tgt_mi_cb = _ArmPicker(
            tgt,
            width_chars=78,
            get_choices=lambda: tuple(_mi_instance_label(m) for m in self._tgt_mis),
        )
        self.tgt_new_db_var = tk.StringVar()
        self._grid_combo_row(tgt, 0, "Subscription", self.tgt_sub_cb)
        self._grid_combo_row(tgt, 1, "Resource group", self.tgt_rg_cb)
        self._grid_combo_row(tgt, 2, "Managed instance", self.tgt_mi_cb)
        ttk.Label(tgt, text="New database name:").grid(row=3, column=0, sticky=tk.W, padx=4, pady=3)
        ttk.Entry(tgt, textvariable=self.tgt_new_db_var, width=76).grid(
            row=3, column=1, sticky=tk.EW, padx=4, pady=3
        )
        tgt.columnconfigure(1, weight=1)
        self.tgt_sub_cb.bind("<<ComboboxSelected>>", _sel(self._on_tgt_sub_changed))
        self.tgt_rg_cb.bind("<<ComboboxSelected>>", _sel(self._on_tgt_rg_changed))
        self.tgt_mi_cb.bind("<<ComboboxSelected>>", _sel(self._on_tgt_mi_changed))
        self.tgt_new_db_var.trace_add("write", lambda *_: self.frame.after(300, self._persist_session_cache))

        opts = ttk.LabelFrame(scrollable, text="Restore options", padding=10)
        opts.pack(fill=tk.X, padx=10, pady=8)
        self.restore_time_var = tk.StringVar(value="latest")
        self.poll_sec_var = tk.StringVar(value="15")
        self.timeout_sec_var = tk.StringVar(value="7200")
        self._grid_entry_row(
            opts,
            0,
            "Restore point ('latest', or UTC if no offset)",
            self.restore_time_var,
        )
        self._grid_entry_row(opts, 1, "Poll interval (seconds)", self.poll_sec_var)
        self._grid_entry_row(opts, 2, "Max wait (seconds)", self.timeout_sec_var)
        opts.columnconfigure(1, weight=1)

        btn_row = ttk.Frame(scrollable)
        btn_row.pack(fill=tk.X, padx=10, pady=8)
        self.btn_restore_pitr = ttk.Button(
            btn_row, text="Restore (MI PITR)", command=self._on_start_click, width=22
        )
        self.btn_restore_pitr.pack(side=tk.LEFT, padx=(0, 8))
        self.btn_restore_copy = ttk.Button(
            btn_row,
            text="Restore (Copy Managed Database)",
            command=self._on_start_copy_click,
            width=32,
        )
        self.btn_restore_copy.pack(side=tk.LEFT)

        log_frame = ttk.LabelFrame(scrollable, text="Log", padding=6)
        log_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=8)
        self.log = scrolledtext.ScrolledText(log_frame, height=14, wrap=tk.WORD, font=("Consolas", 9))
        self.log.pack(fill=tk.BOTH, expand=True)

        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)

    def _arm_credential(self) -> Tuple[Optional[Any], Optional[str]]:
        try:
            from gui.utils.azure_arm_auth import ensure_arm_credential
        except ImportError:
            from azure_migration_tool.gui.utils.azure_arm_auth import ensure_arm_credential
        return ensure_arm_credential(lambda m: self.frame.after(0, lambda p=m: self._log(p)))

    def _persist_session_cache(self) -> None:
        try:
            from gui.utils.mi_pitr_session_cache import TAB_SINGLE, save_tab_session
        except ImportError:
            from azure_migration_tool.gui.utils.mi_pitr_session_cache import TAB_SINGLE, save_tab_session
        patch: Dict[str, Any] = {
            "subscriptions": list(self._subscriptions),
            "src_sub": (self.src_sub_cb.get() or "").strip(),
            "src_rg": (self.src_rg_cb.get() or "").strip(),
            "src_mi": (self.src_mi_cb.get() or "").strip(),
            "src_db": (self.src_db_cb.get() or "").strip(),
            "tgt_sub": (self.tgt_sub_cb.get() or "").strip(),
            "tgt_rg": (self.tgt_rg_cb.get() or "").strip(),
            "tgt_mi": (self.tgt_mi_cb.get() or "").strip(),
            "tgt_new_db": (self.tgt_new_db_var.get() or "").strip(),
        }
        if self._subscriptions:
            from datetime import datetime, timezone

            patch["subscriptions_saved_utc"] = datetime.now(timezone.utc).isoformat()
        save_tab_session(TAB_SINGLE, patch)

    def _restore_pickers_from_session(self, sess: Dict[str, Any]) -> None:
        mapping = (
            ("src_sub", self.src_sub_cb),
            ("src_rg", self.src_rg_cb),
            ("src_mi", self.src_mi_cb),
            ("src_db", self.src_db_cb),
            ("tgt_sub", self.tgt_sub_cb),
            ("tgt_rg", self.tgt_rg_cb),
            ("tgt_mi", self.tgt_mi_cb),
        )
        for key, widget in mapping:
            val = (sess.get(key) or "").strip()
            if val:
                widget.set(val)
        tgt_db = (sess.get("tgt_new_db") or "").strip()
        if tgt_db:
            self.tgt_new_db_var.set(tgt_db)

    def _bootstrap_from_session_cache(self) -> None:
        try:
            from gui.utils.mi_pitr_session_cache import (
                TAB_SINGLE,
                cached_subscriptions,
                load_tab_session,
                subscriptions_still_fresh,
            )
        except ImportError:
            from azure_migration_tool.gui.utils.mi_pitr_session_cache import (
                TAB_SINGLE,
                cached_subscriptions,
                load_tab_session,
                subscriptions_still_fresh,
            )
        sess = load_tab_session(TAB_SINGLE)
        subs = cached_subscriptions(sess)
        if subs and subscriptions_still_fresh(sess):
            self._apply_loaded_subscriptions(subs, restore_pickers=True)
            self._log("Restored cached subscriptions and last picker values.")
        try:
            from gui.utils.azure_arm_auth import azure_cli_logged_in
        except ImportError:
            from azure_migration_tool.gui.utils.azure_arm_auth import azure_cli_logged_in
        if azure_cli_logged_in():
            self._fetch_and_load_subscriptions()

    def _grid_combo_row(self, parent, row: int, label: str, combo: ttk.Widget) -> None:
        ttk.Label(parent, text=label + ":").grid(row=row, column=0, sticky=tk.W, padx=4, pady=3)
        combo.grid(row=row, column=1, sticky=tk.EW, padx=4, pady=3)

    def _grid_entry_row(self, parent, row: int, label: str, var: tk.StringVar) -> None:
        ttk.Label(parent, text=label + ":").grid(row=row, column=0, sticky=tk.W, padx=4, pady=3)
        ttk.Entry(parent, textvariable=var, width=76).grid(row=row, column=1, sticky=tk.EW, padx=4, pady=3)

    def _subscription_index_from_display(self, raw: str) -> int:
        raw = (raw or "").strip()
        if not raw or not self._subscriptions:
            return -1
        vals = _combo_values_from_subscriptions(self._subscriptions)
        try:
            return vals.index(raw)
        except ValueError:
            return -1

    def _src_mi_index_from_label(self, raw: str) -> int:
        raw = (raw or "").strip()
        for i, m in enumerate(self._src_mis):
            if _mi_instance_label(m) == raw:
                return i
        return -1

    def _tgt_mi_index_from_label(self, raw: str) -> int:
        raw = (raw or "").strip()
        for i, m in enumerate(self._tgt_mis):
            if _mi_instance_label(m) == raw:
                return i
        return -1

    def _clear_src_downstream(self, from_rg: bool = False) -> None:
        if not from_rg:
            self._src_rgs = []
            self.src_rg_cb.set("")
            self.src_rg_cb.refresh_suggestions()
        self._src_mis = []
        self.src_mi_cb.set("")
        self.src_mi_cb.refresh_suggestions()
        self._src_dbs = []
        self.src_db_filter_var.set("")
        self.src_db_count_var.set("")
        self.src_db_cb.set("")
        self.src_db_cb.refresh_suggestions()

    def _clear_tgt_downstream(self, from_rg: bool = False) -> None:
        if not from_rg:
            self._tgt_rgs = []
            self.tgt_rg_cb.set("")
            self.tgt_rg_cb.refresh_suggestions()
        self._tgt_mis = []
        self.tgt_mi_cb.set("")
        self.tgt_mi_cb.refresh_suggestions()

    def _subscription_id_at_combo_index(self, idx: int) -> Optional[str]:
        if idx < 0 or idx >= len(self._subscriptions):
            return None
        return self._subscriptions[idx]["subscription_id"]

    def _filtered_src_dbs(self) -> List[str]:
        q = (self.src_db_filter_var.get() or "").strip().lower()
        if not q:
            return list(self._src_dbs)
        return [d for d in self._src_dbs if q in d.lower()]

    def _update_src_db_count_label(self) -> None:
        total = len(self._src_dbs)
        visible = len(self._filtered_src_dbs())
        if (self.src_db_filter_var.get() or "").strip():
            self.src_db_count_var.set(f"Showing {visible} of {total}")
        elif total:
            self.src_db_count_var.set(f"{total} database(s)")
        else:
            self.src_db_count_var.set("")

    def _on_src_db_filter_changed(self) -> None:
        self.src_db_cb.refresh_suggestions()
        self._update_src_db_count_label()

    def _update_azure_subs_button_label(self) -> None:
        try:
            from gui.utils.azure_arm_auth import azure_subscriptions_button_label
        except ImportError:
            from azure_migration_tool.gui.utils.azure_arm_auth import azure_subscriptions_button_label
        try:
            self.btn_load_subs.configure(text=azure_subscriptions_button_label())
        except tk.TclError:
            pass

    def _on_azure_subs_right_click(self, event: tk.Event) -> None:
        if self._busy:
            return
        try:
            self._azure_subs_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self._azure_subs_menu.grab_release()

    def _azure_refresh_sign_in(self) -> None:
        if self._busy:
            return

        def run() -> None:
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Refreshing Azure sign-in…"))
            try:
                try:
                    from gui.utils.azure_arm_auth import refresh_azure_sign_in
                except ImportError:
                    from azure_migration_tool.gui.utils.azure_arm_auth import refresh_azure_sign_in
                ok = refresh_azure_sign_in(
                    lambda m: self.frame.after(0, lambda p=m: self._log(p)),
                )
            except Exception as ex:
                ok = False
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))

            def done() -> None:
                self._set_busy(False)
                self._update_azure_subs_button_label()
                if ok:
                    self._log("[OK] Sign-in refreshed. Right-click → Load subscriptions if needed.")

            self.frame.after(0, done)

        threading.Thread(target=run, daemon=True).start()

    def _on_azure_primary_button(self) -> None:
        try:
            from gui.utils.azure_arm_auth import azure_cli_logged_in
        except ImportError:
            from azure_migration_tool.gui.utils.azure_arm_auth import azure_cli_logged_in
        if azure_cli_logged_in():
            self._azure_sign_out()
        else:
            self._fetch_and_load_subscriptions()

    def _fetch_and_load_subscriptions(self) -> None:
        if self._busy:
            return

        def run() -> None:
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Connecting to Azure and loading subscriptions…"))
            try:
                try:
                    from gui.utils.azure_arm_auth import fetch_arm_subscriptions
                except ImportError:
                    from azure_migration_tool.gui.utils.azure_arm_auth import fetch_arm_subscriptions

                rows, err = fetch_arm_subscriptions(
                    lambda m: self.frame.after(0, lambda p=m: self._log(p)),
                )
                if err:
                    self.frame.after(0, lambda e=err: self._on_subscription_load_error(e))
                    return
                if not rows:
                    self.frame.after(0, lambda: self._log("[X] No subscriptions returned."))
                    self.frame.after(0, lambda: messagebox.showwarning("Azure", "No subscriptions found."))
                    return
                self.frame.after(0, lambda r=rows: self._apply_loaded_subscriptions(r))
            except Exception as ex:
                self.frame.after(0, lambda e=str(ex): self._on_subscription_load_error(e))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _apply_loaded_subscriptions(
        self,
        rows: List[Dict[str, str]],
        *,
        restore_pickers: bool = True,
    ) -> None:
        self._subscriptions = rows
        self.src_sub_cb.refresh_suggestions()
        self.tgt_sub_cb.refresh_suggestions()
        try:
            from gui.utils.mi_pitr_session_cache import TAB_SINGLE, load_tab_session
        except ImportError:
            from azure_migration_tool.gui.utils.mi_pitr_session_cache import TAB_SINGLE, load_tab_session
        sess = load_tab_session(TAB_SINGLE) if restore_pickers else {}
        if restore_pickers and (sess.get("src_sub") or sess.get("tgt_sub")):
            self._restore_pickers_from_session(sess)
        else:
            self._clear_src_downstream()
            self._clear_tgt_downstream()
            self.src_sub_cb.set("")
            self.tgt_sub_cb.set("")
        self._log(f"[OK] Loaded {len(rows)} subscription(s). Pick subscription, then resource group.")
        self._update_azure_subs_button_label()
        self._persist_session_cache()

    def _on_subscription_load_error(self, err: str) -> None:
        self._log(f"[X] {err}")
        try:
            from gui.utils.azure_arm_auth import format_user_azure_error
        except ImportError:
            from azure_migration_tool.gui.utils.azure_arm_auth import format_user_azure_error
        messagebox.showerror("Azure", format_user_azure_error(err))
        self._update_azure_subs_button_label()

    def _azure_sign_out(self) -> None:
        if self._busy:
            return

        def run() -> None:
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Signing out of Azure CLI…"))
            try:
                try:
                    from gui.utils.azure_arm_auth import sign_out_azure
                except ImportError:
                    from azure_migration_tool.gui.utils.azure_arm_auth import sign_out_azure
                ok = sign_out_azure(lambda m: self.frame.after(0, lambda p=m: self._log(p)))
            except Exception as ex:
                ok = False
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))

            def done() -> None:
                try:
                    from gui.utils.mi_pitr_session_cache import TAB_SINGLE, save_tab_session
                except ImportError:
                    from azure_migration_tool.gui.utils.mi_pitr_session_cache import (
                        TAB_SINGLE,
                        save_tab_session,
                    )
                save_tab_session(TAB_SINGLE, {"subscriptions": [], "src_sub": "", "tgt_sub": ""})
                self._subscriptions = []
                self.src_sub_cb.refresh_suggestions()
                self.tgt_sub_cb.refresh_suggestions()
                self._clear_src_downstream()
                self._clear_tgt_downstream()
                self._set_busy(False)
                self._update_azure_subs_button_label()
                if ok:
                    self._log("[OK] Signed out.")

            self.frame.after(0, done)

        threading.Thread(target=run, daemon=True).start()

    def _on_src_sub_changed(self) -> None:
        self.src_sub_cb.restore_full_suggestions()
        idx = self._subscription_index_from_display(self.src_sub_cb.get())
        if idx < 0:
            self._clear_src_downstream()
            return
        sub_id = self._subscription_id_at_combo_index(idx)
        if not sub_id:
            self._clear_src_downstream()
            return

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log(f"Loading resource groups (source)…"))
            try:
                cred, arm_err = self._arm_credential()
                if arm_err or cred is None:
                    self.frame.after(0, lambda e=arm_err or "Azure sign-in failed": self._log(f"[X] {e}"))
                    return
                rgs, err = list_resource_groups(cred, sub_id)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    return

                def apply():
                    self._src_rgs = rgs
                    self.src_rg_cb.refresh_suggestions()
                    self._clear_src_downstream(from_rg=True)
                    self.src_rg_cb.set(rgs[0] if len(rgs) == 1 else "")
                    self._log(f"[OK] {len(rgs)} resource group(s) (source).")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_src_rg_changed(self) -> None:
        self.src_rg_cb.restore_full_suggestions()
        sidx = self._subscription_index_from_display(self.src_sub_cb.get())
        if sidx < 0:
            self._clear_src_downstream()
            return
        sub_id = self._subscription_id_at_combo_index(sidx)
        rg = (self.src_rg_cb.get() or "").strip()
        if not sub_id or not rg:
            self._clear_src_downstream(from_rg=True)
            return

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log(f"Loading managed instances in {rg}…"))
            try:
                cred = get_shared_azure_credential(lambda m: self.frame.after(0, lambda p=m: self._log(p)))
                mis, err = list_managed_instances_in_resource_group(cred, sub_id, rg)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    return

                def apply():
                    self._src_mis = mis
                    self.src_mi_cb.refresh_suggestions()
                    self._src_dbs = []
                    self.src_db_cb.set("")
                    self.src_db_cb.refresh_suggestions()
                    labels = tuple(_mi_instance_label(m) for m in mis)
                    self.src_mi_cb.set(labels[0] if len(labels) == 1 else "")
                    self._log(f"[OK] {len(mis)} managed instance(s) in {rg}.")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_src_mi_changed(self) -> None:
        self.src_mi_cb.restore_full_suggestions()
        sidx = self._subscription_index_from_display(self.src_sub_cb.get())
        if sidx < 0:
            self._clear_src_downstream()
            return
        sub_id = self._subscription_id_at_combo_index(sidx)
        rg = (self.src_rg_cb.get() or "").strip()
        mi_idx = self._src_mi_index_from_label(self.src_mi_cb.get())
        if not sub_id or not rg or mi_idx < 0:
            self._src_dbs = []
            self.src_db_cb.set("")
            self.src_db_cb.refresh_suggestions()
            return
        mi_name = self._src_mis[mi_idx]["name"]

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log(f"Loading databases on {mi_name}…"))
            try:
                cred = get_shared_azure_credential(lambda m: self.frame.after(0, lambda p=m: self._log(p)))
                dbs, err = list_managed_databases(cred, sub_id, rg, mi_name)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    return

                def apply():
                    self._src_dbs = dbs
                    self.src_db_filter_var.set("")
                    self.src_db_cb.set("")
                    self.src_db_cb.refresh_suggestions()
                    self._update_src_db_count_label()
                    self._log(f"[OK] {len(dbs)} database(s) on {mi_name}. Pick one from the Database list.")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_tgt_sub_changed(self) -> None:
        self.tgt_sub_cb.restore_full_suggestions()
        idx = self._subscription_index_from_display(self.tgt_sub_cb.get())
        if idx < 0:
            self._clear_tgt_downstream()
            return
        sub_id = self._subscription_id_at_combo_index(idx)
        if not sub_id:
            self._clear_tgt_downstream()
            return

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log(f"Loading resource groups (target)…"))
            try:
                cred, arm_err = self._arm_credential()
                if arm_err or cred is None:
                    self.frame.after(0, lambda e=arm_err or "Azure sign-in failed": self._log(f"[X] {e}"))
                    return
                rgs, err = list_resource_groups(cred, sub_id)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    return

                def apply():
                    self._tgt_rgs = rgs
                    self.tgt_rg_cb.refresh_suggestions()
                    self._clear_tgt_downstream(from_rg=True)
                    self.tgt_rg_cb.set(rgs[0] if len(rgs) == 1 else "")
                    self._log(f"[OK] {len(rgs)} resource group(s) (target).")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_tgt_rg_changed(self) -> None:
        self.tgt_rg_cb.restore_full_suggestions()
        sidx = self._subscription_index_from_display(self.tgt_sub_cb.get())
        if sidx < 0:
            self._clear_tgt_downstream()
            return
        sub_id = self._subscription_id_at_combo_index(sidx)
        rg = (self.tgt_rg_cb.get() or "").strip()
        if not sub_id or not rg:
            self._clear_tgt_downstream(from_rg=True)
            return

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log(f"Loading managed instances (target) in {rg}…"))
            try:
                cred = get_shared_azure_credential(lambda m: self.frame.after(0, lambda p=m: self._log(p)))
                mis, err = list_managed_instances_in_resource_group(cred, sub_id, rg)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    return

                def apply():
                    self._tgt_mis = mis
                    self.tgt_mi_cb.refresh_suggestions()
                    labels = tuple(_mi_instance_label(m) for m in mis)
                    self.tgt_mi_cb.set(labels[0] if len(labels) == 1 else "")
                    self._log(f"[OK] {len(mis)} managed instance(s) (target).")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_tgt_mi_changed(self) -> None:
        # Target MI only needs name for restore PUT; no need to list DBs on target.
        pass

    def _resolve_src_ids(self) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str], Optional[str]]:
        """Returns (sub_id, rg, mi_name, db_name, error)."""
        sidx = self._subscription_index_from_display(self.src_sub_cb.get())
        sub = self._subscription_id_at_combo_index(sidx)
        rg = (self.src_rg_cb.get() or "").strip()
        mi_i = self._src_mi_index_from_label(self.src_mi_cb.get())
        db = (self.src_db_cb.get() or "").strip()
        if not self._subscriptions:
            return None, None, None, None, "Load subscriptions first."
        if not sub:
            return None, None, None, None, "Select a source subscription."
        if not rg:
            return None, None, None, None, "Select a source resource group."
        if mi_i < 0:
            return None, None, None, None, "Select a source managed instance."
        mi = self._src_mis[mi_i]["name"]
        if not db:
            return None, None, None, None, "Select a source database."
        if db not in self._src_dbs:
            return None, None, None, None, "Select a source database from the list (or reload MI)."
        return sub, rg, mi, db, None

    def _resolve_tgt_ids(self) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
        """Returns (sub_id, rg, mi_name, error)."""
        sidx = self._subscription_index_from_display(self.tgt_sub_cb.get())
        sub = self._subscription_id_at_combo_index(sidx)
        rg = (self.tgt_rg_cb.get() or "").strip()
        mi_i = self._tgt_mi_index_from_label(self.tgt_mi_cb.get())
        if not sub:
            return None, None, None, "Select a target subscription."
        if not rg:
            return None, None, None, "Select a target resource group."
        if mi_i < 0:
            return None, None, None, "Select a target managed instance."
        mi = self._tgt_mis[mi_i]["name"]
        return sub, rg, mi, None

    def _copy_source_to_target(self) -> None:
        """Copy source subscription / RG / MI to target (same names on target side after ARM reload)."""
        if self._busy:
            return
        if get_shared_azure_credential is None:
            messagebox.showerror("Error", "azure-identity / utils.azure_shared_credential not available.")
            return
        sidx = self._subscription_index_from_display(self.src_sub_cb.get())
        if sidx < 0 or sidx >= len(self._subscriptions):
            messagebox.showwarning("Copy", "Select a source subscription first.")
            return
        src_rg = (self.src_rg_cb.get() or "").strip()
        mi_i = self._src_mi_index_from_label(self.src_mi_cb.get())
        if not src_rg or mi_i < 0:
            messagebox.showwarning("Copy", "Select source resource group and managed instance first.")
            return
        src_mi_name = self._src_mis[mi_i]["name"]

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Copying source → target (loading target ARM lists)…"))
            try:
                cred = get_shared_azure_credential(lambda m: self.frame.after(0, lambda p=m: self._log(p)))
                sub_id = self._subscriptions[sidx]["subscription_id"]
                rgs, err = list_resource_groups(cred, sub_id)
                if err:
                    self.frame.after(0, lambda: self._log(f"[X] {err}"))
                    self.frame.after(0, lambda: messagebox.showerror("Copy failed", err))
                    return
                mis, err2 = list_managed_instances_in_resource_group(cred, sub_id, src_rg)
                if err2:
                    self.frame.after(0, lambda: self._log(f"[X] {err2}"))
                    self.frame.after(0, lambda: messagebox.showerror("Copy failed", err2))
                    return

                def apply():
                    vals = _combo_values_from_subscriptions(self._subscriptions)
                    self.tgt_sub_cb.refresh_suggestions()
                    if vals and 0 <= sidx < len(vals):
                        self.tgt_sub_cb.set(vals[sidx])
                    self._tgt_rgs = rgs
                    self.tgt_rg_cb.refresh_suggestions()
                    self.tgt_rg_cb.set(src_rg if src_rg in rgs else (rgs[0] if rgs else ""))
                    self._tgt_mis = mis
                    self.tgt_mi_cb.refresh_suggestions()
                    labels = tuple(_mi_instance_label(m) for m in mis)
                    if labels:
                        pick = 0
                        for j, m in enumerate(mis):
                            if m.get("name") == src_mi_name:
                                pick = j
                                break
                        self.tgt_mi_cb.set(labels[pick])
                    self._log("[OK] Target dropdowns updated from source selection.")

                self.frame.after(0, apply)
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
                self.frame.after(0, lambda: messagebox.showerror("Copy failed", str(ex)))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _cred_log(self, msg: str) -> None:
        self.frame.after(0, lambda: self._log(msg))

    def _on_test_click(self) -> None:
        if self._busy:
            return
        if get_shared_azure_credential is None:
            messagebox.showerror("Error", "azure-identity / utils.azure_shared_credential not available.")
            return
        tgt_sub, tgt_rg, tgt_mi, err = self._resolve_tgt_ids()
        if err:
            messagebox.showwarning("Missing fields", err)
            return

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Getting Azure credential…"))
            try:
                cred = get_shared_azure_credential(self._cred_log)
                loc, e2 = get_managed_instance_location(cred, tgt_sub, tgt_rg, tgt_mi)
                if e2:
                    self.frame.after(0, lambda: self._log(f"[X] {e2}"))
                    self.frame.after(0, lambda: messagebox.showerror("Test failed", e2))
                else:
                    self.frame.after(0, lambda: self._log(f"[OK] Target MI location: {loc}"))
                    self.frame.after(
                        0,
                        lambda: messagebox.showinfo("Test OK", f"Target managed instance location:\n{loc}"),
                    )
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
                self.frame.after(0, lambda: messagebox.showerror("Error", str(ex)))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_start_copy_click(self) -> None:
        if self._busy:
            return
        if get_shared_azure_credential is None:
            messagebox.showerror("Error", "azure-identity not available.")
            return

        src_sub, src_rg, src_mi, src_db, e1 = self._resolve_src_ids()
        if e1:
            messagebox.showwarning("Source", e1)
            return
        tgt_sub, tgt_rg, tgt_mi, e2 = self._resolve_tgt_ids()
        if e2:
            messagebox.showwarning("Target", e2)
            return
        new_db = (self.tgt_new_db_var.get() or "").strip()
        if not new_db:
            messagebox.showwarning("Target", "Enter the target database name.")
            return
        if (
            src_sub.casefold() == tgt_sub.casefold()
            and src_rg.casefold() == tgt_rg.casefold()
            and src_mi.casefold() == tgt_mi.casefold()
        ):
            messagebox.showerror(
                "Copy managed database",
                "Source and target must be different managed instances.",
            )
            return

        try:
            poll_sec = float(self.poll_sec_var.get().strip() or "15")
            timeout_sec = float(self.timeout_sec_var.get().strip() or "7200")
        except ValueError:
            messagebox.showerror("Invalid number", "Poll interval and max wait must be numbers.")
            return

        drop_final_for_cutover = False
        try:
            cred_chk = get_shared_azure_credential(self._cred_log)
        except Exception as ex:
            messagebox.showerror("Azure", str(ex))
            return

        if src_db.casefold() == new_db.casefold():
            ex_final, _ = managed_database_exists(
                cred_chk,
                subscription_id=tgt_sub,
                resource_group=tgt_rg,
                managed_instance=tgt_mi,
                database_name=new_db,
            )
            if ex_final:
                messagebox.showerror(
                    "Target database already exists",
                    f"'{new_db}' already exists on target. Drop it first or use MI PITR.",
                )
                return
        else:
            live_exists, live_chk_err = managed_database_exists(
                cred_chk,
                subscription_id=tgt_sub,
                resource_group=tgt_rg,
                managed_instance=tgt_mi,
                database_name=new_db,
            )
            if live_exists:
                if not messagebox.askokcancel(
                    "Target database already exists",
                    (
                        f"'{new_db}' exists on target.\n\n"
                        f"Copy will use Azure name '{src_db}' (same as source), then drop '{new_db}' "
                        f"and rename to '{new_db}'.\n\nOK to continue?"
                    ),
                ):
                    return
                drop_final_for_cutover = True
            elif live_chk_err:
                messagebox.showwarning("Target check", live_chk_err)

        def run():
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("Starting managed database COPY…"))

            def plog(m: str) -> None:
                self.frame.after(0, lambda p=m: self._log(p))

            try:
                cred = get_shared_azure_credential(self._cred_log)
                src_loc, err = get_managed_instance_location(cred, src_sub, src_rg, src_mi)
                if err or not src_loc:
                    plog(f"[X] Source MI location: {err}")
                    return
                mi_fqdn, fqdn_err = get_managed_instance_fqdn(cred, tgt_sub, tgt_rg, tgt_mi)
                if fqdn_err or not mi_fqdn:
                    plog(f"[X] Target MI host: {fqdn_err}")
                    return

                copy_arm_name = src_db
                rename_needed = new_db.casefold() != copy_arm_name.casefold()
                if rename_needed:
                    plog(
                        f"Copy ARM name '{copy_arm_name}' (must match source); "
                        f"final name '{new_db}' after completeMove."
                    )
                plog("Using fresh copy (latest source data; not resuming prior ARM copy history).")

                ok, msg = run_managed_database_copy(
                    cred,
                    source_subscription_id=src_sub,
                    source_resource_group=src_rg,
                    source_managed_instance=src_mi,
                    source_database=src_db,
                    source_location=src_loc,
                    destination_subscription_id=tgt_sub,
                    destination_resource_group=tgt_rg,
                    destination_managed_instance=tgt_mi,
                    destination_database=copy_arm_name,
                    poll_interval_sec=max(15.0, poll_sec),
                    timeout_sec=timeout_sec,
                    log=plog,
                )
                if not ok:
                    plog(f"[X] {msg}")
                    self.frame.after(0, lambda: messagebox.showerror("Copy failed", msg[:1500]))
                    return
                plog(f"[OK] {msg}")
                if rename_needed:
                    final_live, _ = managed_database_exists(
                        cred,
                        subscription_id=tgt_sub,
                        resource_group=tgt_rg,
                        managed_instance=tgt_mi,
                        database_name=new_db,
                    )
                    do_drop = drop_final_for_cutover or final_live
                    if do_drop:
                        dres = delete_managed_database(
                            cred,
                            subscription_id=tgt_sub,
                            resource_group=tgt_rg,
                            managed_instance=tgt_mi,
                            database_name=new_db,
                        )
                        if dres.ok and dres.async_operation_url:
                            poll_async_operation(
                                cred,
                                dres.async_operation_url,
                                poll_interval_sec=poll_sec,
                                timeout_sec=timeout_sec,
                                log=plog,
                            )
                    ok_ren, ren_err = rename_managed_user_database_on_instance(
                        host=mi_fqdn,
                        from_database=copy_arm_name,
                        to_database=new_db,
                        log=plog,
                    )
                    if not ok_ren:
                        plog(f"[X] Rename: {ren_err}")
                        return
                self.frame.after(
                    0, lambda: messagebox.showinfo("Copy complete", f"Database '{new_db}' on '{tgt_mi}'.")
                )
            except Exception as ex:
                plog(f"[X] {ex}")
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()

    def _on_start_click(self) -> None:
        if self._busy:
            return
        if get_shared_azure_credential is None:
            messagebox.showerror("Error", "azure-identity / utils.azure_shared_credential not available.")
            return

        src_sub, src_rg, src_mi, src_db, e1 = self._resolve_src_ids()
        if e1:
            messagebox.showwarning("Source", e1)
            return
        tgt_sub, tgt_rg, tgt_mi, e2 = self._resolve_tgt_ids()
        if e2:
            messagebox.showwarning("Target", e2)
            return
        new_db = (self.tgt_new_db_var.get() or "").strip()
        if not new_db:
            messagebox.showwarning("Target", "Enter the new database name on the target MI.")
            return
        rp_raw = self.restore_time_var.get().strip()

        try:
            poll_sec = float(self.poll_sec_var.get().strip() or "15")
            timeout_sec = float(self.timeout_sec_var.get().strip() or "7200")
        except ValueError:
            messagebox.showerror("Invalid number", "Poll interval and max wait must be numbers.")
            return

        # An explicit timestamp is validated now so typos surface before any Azure work;
        # the point actually used is resolved once the source restore window is known.
        if rp_raw.lower() not in AUTO_RESTORE_POINT_KEYWORDS:
            _, rp_err = normalize_restore_point_in_time(rp_raw)
            if rp_err:
                messagebox.showerror("Restore time", rp_err)
                return

        source_arm = managed_database_id(src_sub, src_rg, src_mi, src_db)

        staging_swap = False
        try:
            cred_chk = get_shared_azure_credential(self._cred_log)
        except Exception as ex:
            messagebox.showerror("Azure", f"Could not get credentials to check the target database: {ex}")
            return
        live_exists, live_chk_err = managed_database_exists(
            cred_chk,
            subscription_id=tgt_sub,
            resource_group=tgt_rg,
            managed_instance=tgt_mi,
            database_name=new_db,
        )
        if live_chk_err:
            messagebox.showwarning(
                "Target check",
                f"Could not verify whether '{new_db}' exists (will re-check before restore):\n{live_chk_err}",
            )
        elif live_exists:
            staged = pitr_staging_database_name(new_db)
            if not messagebox.askokcancel(
                "Target database already exists",
                (
                    f"'{new_db}' already exists on '{tgt_mi}'.\n\n"
                    f"OK = continue: PITR to '{staged}', drop '{new_db}', rename staging to '{new_db}'.\n"
                    "Cancel = stop (nothing changed).\n\n"
                    "Rename is blocked if the database is in a failover group."
                ),
            ):
                return
            st_exists, st_err = managed_database_exists(
                cred_chk,
                subscription_id=tgt_sub,
                resource_group=tgt_rg,
                managed_instance=tgt_mi,
                database_name=staged,
            )
            if st_exists:
                messagebox.showerror(
                    "Staging name blocked",
                    f"Database '{staged}' already exists on the target MI. Drop or rename it first.",
                )
                return
            if st_err:
                messagebox.showwarning(
                    "Target check",
                    f"Could not verify staging name '{staged}': {st_err}",
                )
            staging_swap = True

        pf = preflight_point_in_time_restore(
            cred_chk,
            source_database_arm_id=source_arm,
            requested=rp_raw,
        )
        if not pf.ok:
            warn_lines = "\n".join(f"  ! {w}" for w in pf.warnings)
            msg = pf.error or "PITR preflight failed."
            if warn_lines:
                msg += "\n" + warn_lines
            messagebox.showerror(
                "PITR preflight failed",
                msg + "\n\nNo target database was deleted.",
            )
            return

        def run(use_staging_swap: bool = staging_swap):
            self.frame.after(0, lambda: self._set_busy(True))
            self.frame.after(0, lambda: self._log("=" * 60))
            self.frame.after(0, lambda: self._log("Starting MI PITR restore (ARM)…"))
            self.frame.after(0, lambda: self._log(f"Source database ARM ID:\n{source_arm}"))
            self.frame.after(0, lambda: self._log(f"Restore point requested: {rp_raw or 'latest'}"))
            if pf.restore_point:
                self.frame.after(0, lambda r=pf.restore_point: self._log(f"Preflight restore point (UTC): {r}"))

            def plog(m: str) -> None:
                self.frame.after(0, lambda p=m: self._log(p))

            try:
                cred = get_shared_azure_credential(self._cred_log)

                loc, err = get_managed_instance_location(cred, tgt_sub, tgt_rg, tgt_mi)
                if err or not loc:
                    self.frame.after(0, lambda: self._log(f"[X] Could not read target MI: {err}"))
                    self.frame.after(0, lambda: messagebox.showerror("Error", err or "No location"))
                    return

                use_cutover = use_staging_swap
                restore_as = pitr_staging_database_name(new_db) if use_cutover else new_db
                live_exists, live_err = managed_database_exists(
                    cred,
                    subscription_id=tgt_sub,
                    resource_group=tgt_rg,
                    managed_instance=tgt_mi,
                    database_name=new_db,
                )
                if live_err:
                    plog(f"(could not verify whether '{new_db}' exists: {live_err})")
                elif live_exists and not use_cutover:
                    use_cutover = True
                    restore_as = pitr_staging_database_name(new_db)
                    plog(
                        f"[WARN] Target '{new_db}' already exists. "
                        f"Continuing side-by-side PITR to '{restore_as}', then cutover."
                    )

                mi_fqdn, fqdn_err = get_managed_instance_fqdn(cred, tgt_sub, tgt_rg, tgt_mi)
                if fqdn_err or not mi_fqdn:
                    self.frame.after(
                        0, lambda: self._log(f"[X] Could not read MI host for rename: {fqdn_err}")
                    )
                    self.frame.after(
                        0,
                        lambda: messagebox.showerror("Error", fqdn_err or "Missing MI hostname."),
                    )
                    return

                if use_cutover:
                    staged_exists, staged_err = managed_database_exists(
                        cred,
                        subscription_id=tgt_sub,
                        resource_group=tgt_rg,
                        managed_instance=tgt_mi,
                        database_name=restore_as,
                    )
                    if staged_exists:
                        self.frame.after(
                            0,
                            lambda: self._log(
                                f"[X] Staging database '{restore_as}' already exists. Drop or rename first."
                            ),
                        )
                        self.frame.after(
                            0,
                            lambda: messagebox.showerror(
                                "Staging name blocked",
                                f"Database '{restore_as}' already exists on the target MI.",
                            ),
                        )
                        return
                    self.frame.after(
                        0,
                        lambda: self._log(
                            f"Side-by-side PITR: restoring to '{restore_as}' while '{new_db}' stays online…"
                        ),
                    )

                self.frame.after(0, lambda: self._log(f"Target MI location: {loc}"))

                rp, rp_resolve_err = resolve_restore_point_in_time(
                    cred,
                    source_database_arm_id=source_arm,
                    requested=rp_raw,
                    log=plog,
                )
                if rp_resolve_err or not rp:
                    msg = rp_resolve_err or "Could not determine a restore point."
                    self.frame.after(0, lambda: self._log(f"[X] {msg}"))
                    self.frame.after(0, lambda: messagebox.showerror("Restore time", msg))
                    return
                self.frame.after(0, lambda: self._log(f"Restore point (UTC): {rp}"))
                self.frame.after(0, lambda: self._log("Submitting PUT (PointInTimeRestore)…"))

                start = start_point_in_time_restore(
                    cred,
                    target_subscription_id=tgt_sub,
                    target_resource_group=tgt_rg,
                    target_managed_instance=tgt_mi,
                    new_database_name=restore_as,
                    source_database_arm_id=source_arm,
                    restore_point_in_time_utc=rp,
                    location=loc,
                )

                if not start.ok:
                    self.frame.after(0, lambda: self._log(f"[X] Start failed: {start.error}"))
                    self.frame.after(0, lambda: messagebox.showerror("Start failed", start.error or "Unknown error"))
                    return

                if start.async_operation_url:
                    self.frame.after(0, lambda: self._log(f"Async operation URL:\n{start.async_operation_url}"))

                    ok, msg, body = poll_async_operation(
                        cred,
                        start.async_operation_url,
                        poll_interval_sec=max(5.0, poll_sec),
                        timeout_sec=max(60.0, timeout_sec),
                        log=plog,
                    )
                    if not ok:
                        self.frame.after(0, lambda: self._log(f"[X] Restore failed or timed out: {msg}"))
                        self.frame.after(0, lambda: messagebox.showerror("Restore failed", msg[:1500]))
                    elif use_cutover:
                        self.frame.after(0, lambda: self._log(f"[OK] PITR completed on '{restore_as}': {msg}"))
                        self.frame.after(0, lambda: self._log(f"Cutover: dropping live database '{new_db}'…"))
                        dres = delete_managed_database(
                            cred,
                            subscription_id=tgt_sub,
                            resource_group=tgt_rg,
                            managed_instance=tgt_mi,
                            database_name=new_db,
                        )
                        if not dres.ok:
                            self.frame.after(0, lambda: self._log(f"[X] Delete failed: {dres.error}"))
                            self.frame.after(
                                0,
                                lambda: messagebox.showerror("Delete failed", dres.error or "Unknown"),
                            )
                            return
                        if dres.async_operation_url:
                            ok_del, msg_del, _ = poll_async_operation(
                                cred,
                                dres.async_operation_url,
                                poll_interval_sec=max(5.0, poll_sec),
                                timeout_sec=max(60.0, timeout_sec),
                                log=plog,
                            )
                            if not ok_del:
                                self.frame.after(
                                    0, lambda: self._log(f"[X] Delete did not finish: {msg_del}")
                                )
                                self.frame.after(
                                    0,
                                    lambda: messagebox.showerror("Delete failed or timed out", str(msg_del)[:1500]),
                                )
                                return
                        assert mi_fqdn
                        self.frame.after(
                            0,
                            lambda: self._log(f"Renaming '{restore_as}' → '{new_db}'…"),
                        )
                        ok_ren, ren_err = rename_managed_user_database_on_instance(
                            host=mi_fqdn,
                            from_database=restore_as,
                            to_database=new_db,
                            log=plog,
                        )
                        if not ok_ren:
                            self.frame.after(0, lambda: self._log(f"[X] Rename failed: {ren_err}"))
                            self.frame.after(
                                0, lambda: messagebox.showerror("Rename failed", (ren_err or "")[:1500])
                            )
                            return
                        self.frame.after(0, lambda: self._log(f"[OK] Cutover complete: '{new_db}' is live."))
                        self.frame.after(
                            0,
                            lambda: messagebox.showinfo(
                                "Restore complete",
                                f"Database '{new_db}' on '{tgt_mi}' is live with PITR data.",
                            ),
                        )
                    else:
                        self.frame.after(0, lambda: self._log(f"[OK] Restore completed: {msg}"))
                        self.frame.after(
                            0,
                            lambda: messagebox.showinfo(
                                "Restore complete",
                                f"Database '{new_db}' on '{tgt_mi}' should be available.\n\n{msg}",
                            ),
                        )
                else:
                    self.frame.after(
                        0,
                        lambda: self._log(f"[OK] Request finished without async URL (HTTP {start.http_status})."),
                    )
                    self.frame.after(
                        0,
                        lambda: messagebox.showinfo("Done", "Operation returned without async polling URL."),
                    )
            except Exception as ex:
                self.frame.after(0, lambda: self._log(f"[X] {ex}"))
                self.frame.after(0, lambda: messagebox.showerror("Error", str(ex)))
            finally:
                self.frame.after(0, lambda: self._set_busy(False))

        threading.Thread(target=run, daemon=True).start()
