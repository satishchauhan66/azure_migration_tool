# Author: Satish Chauhan
"""Add/Edit a database row for user / role inventory export — platform-specific fields only."""

from __future__ import annotations

import threading
import tkinter as tk
from tkinter import messagebox, ttk
from typing import Any, Dict, List, Optional, Union

try:
    from gui.utils.database_utils import list_databases, list_db2_databases
    from gui.utils.db2_ssh_discovery import resolve_ssh_credentials_for_db2_row
except ImportError:
    from azure_migration_tool.gui.utils.database_utils import (
        list_databases,
        list_db2_databases,
    )
    from azure_migration_tool.gui.utils.db2_ssh_discovery import (
        resolve_ssh_credentials_for_db2_row,
    )

try:
    from gui.widgets.searchable_picker import enable_combobox_typeahead
except ImportError:
    from azure_migration_tool.gui.widgets.searchable_picker import enable_combobox_typeahead

try:
    from gui.utils import input_history as input_history_mod
except ImportError:
    from azure_migration_tool.gui.utils import input_history as input_history_mod

try:
    from gui.utils.server_config import (
        get_server_config,
        get_server_display_names,
        load_saved_servers,
    )
except ImportError:
    from azure_migration_tool.gui.utils.server_config import (
        get_server_config,
        get_server_display_names,
        load_saved_servers,
    )

try:
    from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll
except ImportError:
    from azure_migration_tool.gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll

try:
    from gui.utils.database_inventory_profiles import (
        delete_by_display_name,
        get_by_display_name,
        list_display_names,
        save_target,
    )
except ImportError:
    from azure_migration_tool.gui.utils.database_inventory_profiles import (
        delete_by_display_name,
        get_by_display_name,
        list_display_names,
        save_target,
    )

AUTH_CHOICES_SQL = [
    ("Microsoft account (MFA)", "entra_mfa"),
    ("Azure CLI (az login)", "azure_cli"),
    ("Windows login", "windows"),
    ("SQL Server login", "sql"),
]
AUTH_LABEL_TO_INTERNAL = {label: val for label, val in AUTH_CHOICES_SQL}
AUTH_INTERNAL_TO_LABEL = {v: k for k, v in AUTH_LABEL_TO_INTERNAL.items()}


def _sql_export_platform(server: str) -> str:
    low = (server or "").strip().lower()
    if "database.windows.net" in low:
        return "azure_mi"
    return "sqlserver"


def open_database_users_row_dialog(
    parent: tk.Misc,
    *,
    title: str = "Database",
    initial: Optional[Dict[str, Any]] = None,
) -> Optional[Union[Dict[str, str], List[Dict[str, str]]]]:
    initial = dict(initial or {})
    results: List[Dict[str, str]] = []
    edit_mode = "edit" in title.lower()
    _CHECKED = "\u2611"
    _UNCHECKED = "\u2610"

    _plat_raw = str(initial.get("platform") or "sql").strip().lower()
    platform_init = "db2" if _plat_raw in ("db2", "ibm db2", "ibm_db2") else "sql"

    dlg = tk.Toplevel(parent)
    dlg.title(title)
    dlg.transient(parent.winfo_toplevel())
    dlg.grab_set()
    dlg.minsize(440, 320)
    dlg.geometry("520x560")
    dlg.resizable(True, True)

    footer = ttk.Frame(dlg, padding=(12, 8))
    footer.pack(side=tk.BOTTOM, fill=tk.X)
    error_var = tk.StringVar(value="")
    tk.Label(footer, textvariable=error_var, fg="#b00020", wraplength=420).pack(
        anchor=tk.W, pady=(0, 6)
    )
    btn_row = ttk.Frame(footer)
    btn_row.pack(fill=tk.X)
    ok_label = "Save row" if initial.get("src_server") else "Add"

    shell = ttk.Frame(dlg)
    shell.pack(side=tk.TOP, fill=tk.BOTH, expand=True)
    canvas = tk.Canvas(shell, highlightthickness=0)
    vsb = ttk.Scrollbar(shell, orient=tk.VERTICAL, command=canvas.yview)
    canvas.configure(yscrollcommand=vsb.set)
    vsb.pack(side=tk.RIGHT, fill=tk.Y)
    canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    body = ttk.Frame(canvas, padding=12)
    win_id = canvas.create_window((0, 0), window=body, anchor="nw")

    def _on_body_configure(_event: tk.Event) -> None:
        canvas.configure(scrollregion=canvas.bbox("all"))

    def _on_canvas_configure(event: tk.Event) -> None:
        canvas.itemconfig(win_id, width=event.width)

    body.bind("<Configure>", _on_body_configure)
    canvas.bind("<Configure>", _on_canvas_configure)
    bind_canvas_vertical_scroll(canvas, body)

    tk.Label(
        body,
        text="Choose the type, or load the same saved connection as the main connection bar.",
        fg="gray",
    ).pack(anchor=tk.W, pady=(0, 8))

    saved_conn_row = ttk.LabelFrame(body, text="Saved connection", padding=8)
    saved_conn_row.pack(fill=tk.X, pady=(0, 8))
    saved_conn_var = tk.StringVar()
    saved_conn_combo = ttk.Combobox(
        saved_conn_row,
        textvariable=saved_conn_var,
        width=48,
        state="readonly",
    )
    saved_conn_combo.pack(side=tk.LEFT, fill=tk.X, expand=True)

    platform_var = tk.StringVar(value=platform_init)
    label_var = tk.StringVar(value=str(initial.get("row_label") or ""))
    server_var = tk.StringVar(value=str(initial.get("src_server") or ""))
    db_var = tk.StringVar(value=str(initial.get("src_db") or ""))
    auth_label_var = tk.StringVar()
    user_var = tk.StringVar(value=str(initial.get("src_user") or ""))
    password_var = tk.StringVar(value=str(initial.get("src_password") or ""))
    host_var = tk.StringVar(value=str(initial.get("src_server") or ""))
    db2_db_var = tk.StringVar(value=str(initial.get("src_db") or ""))
    db2_user_var = tk.StringVar(value=str(initial.get("src_user") or ""))
    db2_pw_var = tk.StringVar(value=str(initial.get("src_password") or ""))
    db2_port_var = tk.StringVar(value=str(initial.get("src_port") or ""))
    include_groups_var = tk.BooleanVar(
        value=str(initial.get("include_db2_groups", "")).lower() in ("1", "true", "yes")
    )
    saved_var = tk.StringVar(value="")
    plat = ttk.LabelFrame(body, text="Database type", padding=10)
    plat.pack(fill=tk.X, pady=(0, 10))
    for text, val in (
        ("SQL Server / Azure SQL", "sql"),
        ("IBM DB2", "db2"),
    ):
        ttk.Radiobutton(plat, text=text, value=val, variable=platform_var).pack(anchor=tk.W)
    tk.Label(
        plat,
        text="Azure hosts (*.database.windows.net) are detected automatically for Entra users.",
        fg="gray",
        font=("Arial", 8),
        wraplength=420,
        justify=tk.LEFT,
    ).pack(anchor=tk.W, pady=(6, 0))

    name_row = ttk.Frame(body)
    name_row.pack(fill=tk.X, pady=(0, 10))
    ttk.Label(name_row, text="Friendly name:").pack(side=tk.LEFT)
    ttk.Entry(name_row, textvariable=label_var, width=36).pack(side=tk.LEFT, padx=(8, 0))
    tk.Label(name_row, text="(optional)", fg="gray").pack(side=tk.LEFT, padx=(6, 0))

    conn = ttk.LabelFrame(body, text="Connection", padding=10)
    conn.pack(fill=tk.X)
    pad = {"padx": 4, "pady": 5}

    sql_panel = ttk.Frame(conn)

    ttk.Label(sql_panel, text="Server").grid(row=0, column=0, sticky=tk.W, **pad)
    server_row_frame = ttk.Frame(sql_panel)
    server_row_frame.grid(row=0, column=1, sticky=tk.EW, **pad)
    _server_full_values: List[str] = []

    def _merged_server_hosts() -> List[str]:
        seen: set[str] = set()
        out: List[str] = []
        for row in load_saved_servers():
            s = str(row.get("server") or "").strip()
            if s and s.lower() not in seen:
                seen.add(s.lower())
                out.append(s)
        try:
            for s in input_history_mod.get_servers():
                t = (s or "").strip()
                if t and t.lower() not in seen:
                    seen.add(t.lower())
                    out.append(t)
        except Exception:
            pass
        return out

    def _refresh_server_combo_values() -> None:
        _server_full_values.clear()
        _server_full_values.extend(_merged_server_hosts())
        server_combo["values"] = _server_full_values
        host_combo["values"] = _server_full_values

    server_combo = ttk.Combobox(server_row_frame, textvariable=server_var, width=32)
    server_combo.pack(side=tk.LEFT, fill=tk.X, expand=True)
    enable_combobox_typeahead(server_combo, get_full_values=lambda: tuple(_server_full_values))
    server_hint = tk.Label(sql_panel, text="", fg="gray", font=("Arial", 8), wraplength=300, justify=tk.LEFT)
    server_hint.grid(row=1, column=1, sticky=tk.W, padx=4)
    sql_db_lbl = ttk.Label(sql_panel, text="Database")
    db_row_frame = ttk.Frame(sql_panel)
    sql_db_combo = ttk.Combobox(
        db_row_frame,
        textvariable=db_var,
        width=32,
        state="normal",
    )
    sql_db_combo.pack(side=tk.LEFT, fill=tk.X, expand=True)
    _sql_db_full_values: List[str] = []

    def _sql_db_combo_values() -> tuple:
        return tuple(_sql_db_full_values)

    enable_combobox_typeahead(sql_db_combo, get_full_values=_sql_db_combo_values)
    sign_in_lbl = ttk.Label(sql_panel, text="Sign-in")
    auth_combo = ttk.Combobox(
        sql_panel,
        textvariable=auth_label_var,
        values=[c[0] for c in AUTH_CHOICES_SQL],
        state="readonly",
        width=37,
    )
    user_lbl = ttk.Label(sql_panel, text="Email")
    _user_full_values: List[str] = []

    def _refresh_user_combo_values() -> None:
        try:
            _user_full_values.clear()
            _user_full_values.extend(input_history_mod.get_usernames())
            user_combo["values"] = _user_full_values
        except Exception:
            pass

    user_combo = ttk.Combobox(sql_panel, textvariable=user_var, width=40)
    enable_combobox_typeahead(user_combo, get_full_values=lambda: tuple(_user_full_values))
    pw_lbl = ttk.Label(sql_panel, text="Password")
    pw_entry = ttk.Entry(sql_panel, textvariable=password_var, width=40, show="*")
    win_hint = tk.Label(sql_panel, text="Uses your current Windows account.", fg="gray")
    sql_panel.columnconfigure(1, weight=1)

    _sql_db_names: List[str] = []
    _sql_db_checked: Dict[str, bool] = {}
    db_pick = ttk.LabelFrame(sql_panel, text="Databases", padding=6)
    db_filter_var = tk.StringVar()
    db_sel_var = tk.StringVar(value="0 selected")
    filter_row = ttk.Frame(db_pick)
    filter_row.pack(fill=tk.X, pady=(0, 4))
    ttk.Label(filter_row, text="Filter:").pack(side=tk.LEFT)
    ttk.Entry(filter_row, textvariable=db_filter_var, width=28).pack(
        side=tk.LEFT, padx=(6, 0), fill=tk.X, expand=True
    )
    list_row = ttk.Frame(db_pick)
    list_row.pack(fill=tk.BOTH, expand=True)
    db_sb = ttk.Scrollbar(list_row)
    sql_db_tree = ttk.Treeview(
        list_row,
        columns=("check", "database"),
        show="headings",
        height=8,
        yscrollcommand=db_sb.set,
    )
    sql_db_tree.heading("check", text="")
    sql_db_tree.heading("database", text="Database")
    sql_db_tree.column("check", width=28, anchor=tk.CENTER, stretch=False)
    sql_db_tree.column("database", width=280, anchor=tk.W)
    db_sb.config(command=sql_db_tree.yview)
    sql_db_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    db_sb.pack(side=tk.RIGHT, fill=tk.Y)
    ttk.Label(db_pick, textvariable=db_sel_var).pack(anchor=tk.W, pady=(4, 0))
    db_btn = ttk.Frame(db_pick)
    db_btn.pack(fill=tk.X, pady=(4, 0))
    ttk.Button(db_btn, text="Refresh list", width=12, command=lambda: None).pack(side=tk.LEFT)
    ttk.Button(db_btn, text="Select all", width=10, command=lambda: None).pack(side=tk.LEFT, padx=(6, 0))
    ttk.Button(db_btn, text="Clear all", width=10, command=lambda: None).pack(side=tk.LEFT, padx=(6, 0))

    def _sql_update_sel_label() -> None:
        n = sum(1 for name in _sql_db_names if _sql_db_checked.get(name))
        db_sel_var.set(f"{n} of {len(_sql_db_names)} selected")

    def _sql_rebuild_db_tree() -> None:
        q = (db_filter_var.get() or "").strip().lower()
        for item in sql_db_tree.get_children():
            sql_db_tree.delete(item)
        for name in _sql_db_names:
            if q and q not in name.lower():
                continue
            mark = _CHECKED if _sql_db_checked.get(name) else _UNCHECKED
            sql_db_tree.insert("", tk.END, values=(mark, name))
        _sql_update_sel_label()
        canvas.after_idle(lambda: canvas.configure(scrollregion=canvas.bbox("all")))

    def _on_sql_db_tree_click(event: tk.Event) -> Optional[str]:
        if sql_db_tree.identify_region(event.x, event.y) != "cell":
            return None
        item = sql_db_tree.identify_row(event.y)
        if not item:
            return None
        name = (sql_db_tree.set(item, "database") or "").strip()
        if not name or name not in _sql_db_checked:
            return None
        _sql_db_checked[name] = not _sql_db_checked.get(name, False)
        mark = _CHECKED if _sql_db_checked[name] else _UNCHECKED
        sql_db_tree.set(item, "check", mark)
        _sql_update_sel_label()
        return "break"

    sql_db_tree.bind("<Button-1>", _on_sql_db_tree_click)
    db_filter_var.trace_add("write", lambda *_: _sql_rebuild_db_tree())

    def _sql_select_all() -> None:
        for name in _sql_db_names:
            _sql_db_checked[name] = True
        _sql_rebuild_db_tree()

    def _sql_clear_all() -> None:
        for name in _sql_db_names:
            _sql_db_checked[name] = False
        _sql_rebuild_db_tree()

    def _selected_sql_databases() -> List[str]:
        return [n for n in _sql_db_names if _sql_db_checked.get(n)]

    def _refresh_sql_database_list() -> None:
        server = server_var.get().strip()
        if not server:
            error_var.set("Enter the server name first.")
            return
        auth = AUTH_LABEL_TO_INTERNAL.get(auth_label_var.get(), "entra_mfa")
        user = user_var.get().strip()
        password = password_var.get() or None
        error_var.set("Loading databases…")

        def run() -> None:
            err: Optional[str] = None
            names: List[str] = []
            try:
                names = list_databases(
                    server=server,
                    auth=auth,
                    user=user,
                    password=password,
                    timeout=30,
                    tk_root=dlg,
                )
            except Exception as exc:
                err = str(exc)

            def done() -> None:
                nonlocal err
                if err:
                    error_var.set(err)
                    return
                error_var.set("")
                keep = set(_selected_sql_databases())
                _sql_db_names.clear()
                _sql_db_checked.clear()
                for n in names:
                    _sql_db_names.append(n)
                    _sql_db_checked[n] = n in keep
                if edit_mode:
                    _sql_db_full_values.clear()
                    _sql_db_full_values.extend(names)
                    sql_db_combo["values"] = list(names)
                    pre = (db_var.get() or "").strip()
                    if pre and pre not in names:
                        sql_db_combo["values"] = [pre] + list(names)
                _sql_rebuild_db_tree()

            dlg.after(0, done)

        threading.Thread(target=run, daemon=True).start()

    for i, child in enumerate(db_btn.winfo_children()):
        if i == 0:
            child.configure(command=_refresh_sql_database_list)
        elif i == 1:
            child.configure(command=_sql_select_all)
        elif i == 2:
            child.configure(command=_sql_clear_all)

    db2_panel = ttk.Frame(conn)

    ttk.Label(db2_panel, text="Host").grid(row=0, column=0, sticky=tk.W, **pad)
    host_combo = ttk.Combobox(db2_panel, textvariable=host_var, width=40)
    host_combo.grid(row=0, column=1, sticky=tk.EW, **pad)
    enable_combobox_typeahead(host_combo, get_full_values=lambda: tuple(_server_full_values))
    ttk.Label(db2_panel, text="Catalog database").grid(row=1, column=0, sticky=tk.W, **pad)
    ttk.Entry(db2_panel, textvariable=db2_db_var, width=40).grid(row=1, column=1, sticky=tk.EW, **pad)
    tk.Label(
        db2_panel,
        text="Type one database you can connect to, click Refresh list, then tick DB(s) to add.",
        fg="gray",
        font=("Arial", 8),
        wraplength=420,
        justify=tk.LEFT,
    ).grid(row=2, column=0, columnspan=2, sticky=tk.W, padx=4)
    ttk.Label(db2_panel, text="User").grid(row=3, column=0, sticky=tk.W, **pad)
    ttk.Entry(db2_panel, textvariable=db2_user_var, width=40).grid(row=3, column=1, sticky=tk.EW, **pad)
    ttk.Label(db2_panel, text="Password").grid(row=4, column=0, sticky=tk.W, **pad)
    ttk.Entry(db2_panel, textvariable=db2_pw_var, width=40, show="*").grid(row=4, column=1, sticky=tk.EW, **pad)
    ttk.Label(db2_panel, text="Port").grid(row=5, column=0, sticky=tk.W, **pad)
    port_row = ttk.Frame(db2_panel)
    port_row.grid(row=5, column=1, sticky=tk.W, **pad)
    ttk.Entry(port_row, textvariable=db2_port_var, width=8).pack(side=tk.LEFT)
    tk.Label(port_row, text="Leave blank for 50000", fg="gray").pack(side=tk.LEFT, padx=(8, 0))

    _db2_db_names: List[str] = []
    _db2_db_checked: Dict[str, bool] = {}
    db2_pick = ttk.LabelFrame(db2_panel, text="Databases on this host", padding=6)
    db2_filter_var = tk.StringVar()
    db2_sel_var = tk.StringVar(value="0 selected")
    db2_filter_row = ttk.Frame(db2_pick)
    db2_filter_row.pack(fill=tk.X, pady=(0, 4))
    ttk.Label(db2_filter_row, text="Filter:").pack(side=tk.LEFT)
    ttk.Entry(db2_filter_row, textvariable=db2_filter_var, width=28).pack(
        side=tk.LEFT, padx=(6, 0), fill=tk.X, expand=True
    )
    db2_list_row = ttk.Frame(db2_pick)
    db2_list_row.pack(fill=tk.BOTH, expand=True)
    db2_sb = ttk.Scrollbar(db2_list_row)
    db2_db_tree = ttk.Treeview(
        db2_list_row,
        columns=("check", "database"),
        show="headings",
        height=8,
        yscrollcommand=db2_sb.set,
    )
    db2_db_tree.heading("check", text="")
    db2_db_tree.heading("database", text="Database")
    db2_db_tree.column("check", width=28, anchor=tk.CENTER, stretch=False)
    db2_db_tree.column("database", width=280, anchor=tk.W)
    db2_sb.config(command=db2_db_tree.yview)
    db2_db_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    db2_sb.pack(side=tk.RIGHT, fill=tk.Y)
    ttk.Label(db2_pick, textvariable=db2_sel_var).pack(anchor=tk.W, pady=(4, 0))
    db2_btn = ttk.Frame(db2_pick)
    db2_btn.pack(fill=tk.X, pady=(4, 0))

    def _db2_update_sel_label() -> None:
        n = sum(1 for name in _db2_db_names if _db2_db_checked.get(name))
        db2_sel_var.set(f"{n} of {len(_db2_db_names)} selected")

    def _db2_rebuild_db_tree() -> None:
        q = (db2_filter_var.get() or "").strip().lower()
        for item in db2_db_tree.get_children():
            db2_db_tree.delete(item)
        for name in _db2_db_names:
            if q and q not in name.lower():
                continue
            mark = _CHECKED if _db2_db_checked.get(name) else _UNCHECKED
            db2_db_tree.insert("", tk.END, values=(mark, name))
        _db2_update_sel_label()
        canvas.after_idle(lambda: canvas.configure(scrollregion=canvas.bbox("all")))

    def _on_db2_db_tree_click(event: tk.Event) -> Optional[str]:
        if db2_db_tree.identify_region(event.x, event.y) != "cell":
            return None
        item = db2_db_tree.identify_row(event.y)
        if not item:
            return None
        name = (db2_db_tree.set(item, "database") or "").strip()
        if not name or name not in _db2_db_checked:
            return None
        _db2_db_checked[name] = not _db2_db_checked.get(name, False)
        mark = _CHECKED if _db2_db_checked[name] else _UNCHECKED
        db2_db_tree.set(item, "check", mark)
        _db2_update_sel_label()
        return "break"

    db2_db_tree.bind("<Button-1>", _on_db2_db_tree_click)
    db2_filter_var.trace_add("write", lambda *_: _db2_rebuild_db_tree())

    def _db2_select_all() -> None:
        for name in _db2_db_names:
            _db2_db_checked[name] = True
        _db2_rebuild_db_tree()

    def _db2_clear_all() -> None:
        for name in _db2_db_names:
            _db2_db_checked[name] = False
        _db2_rebuild_db_tree()

    def _selected_db2_databases() -> List[str]:
        return [n for n in _db2_db_names if _db2_db_checked.get(n)]

    def _refresh_db2_database_list() -> None:
        host = host_var.get().strip()
        catalog = db2_db_var.get().strip()
        user = db2_user_var.get().strip()
        pw = db2_pw_var.get()
        port_text = db2_port_var.get().strip() or "50000"
        if not host:
            error_var.set("Enter the DB2 host first.")
            return
        if not user or not pw:
            error_var.set("Enter DB2 user and password.")
            return
        if not catalog:
            error_var.set(
                "Enter one database you can connect to (not your user id), then Refresh list."
            )
            return
        error_var.set("Loading databases you can access…")

        def run() -> None:
            err: Optional[str] = None
            names: List[str] = []
            try:
                ssh_user, ssh_password, ssh_port, ssh_key_path = resolve_ssh_credentials_for_db2_row(
                    {
                        "src_server": host,
                        "src_user": user,
                        "src_password": pw,
                        "ssh_port": "22",
                    }
                )
                names = list_db2_databases(
                    host=host,
                    user=user,
                    password=pw,
                    catalog_database=catalog or None,
                    port=int(port_text),
                    ssh_user=ssh_user,
                    ssh_password=ssh_password,
                    ssh_port=ssh_port,
                    ssh_key_path=ssh_key_path,
                    try_ssh_first=True,
                )
            except Exception as exc:
                err = str(exc)

            def done() -> None:
                if err:
                    error_var.set(err)
                    return
                error_var.set("")
                keep = set(_selected_db2_databases())
                _db2_db_names.clear()
                _db2_db_checked.clear()
                for name in names:
                    _db2_db_names.append(name)
                    _db2_db_checked[name] = name in keep or name.casefold() == catalog.casefold()
                _db2_rebuild_db_tree()

            dlg.after(0, done)

        threading.Thread(target=run, daemon=True).start()

    ttk.Button(db2_btn, text="Refresh list", width=12, command=_refresh_db2_database_list).pack(
        side=tk.LEFT
    )
    ttk.Button(db2_btn, text="Select all", width=10, command=_db2_select_all).pack(side=tk.LEFT, padx=(6, 0))
    ttk.Button(db2_btn, text="Clear all", width=10, command=_db2_clear_all).pack(side=tk.LEFT, padx=(6, 0))

    ttk.Checkbutton(
        db2_panel,
        text="Include groups in export",
        variable=include_groups_var,
    ).grid(row=7, column=0, columnspan=2, sticky=tk.W, padx=4, pady=(8, 0))
    db2_panel.columnconfigure(1, weight=1)

    saved_row = ttk.LabelFrame(body, text="My saved databases", padding=8)
    saved_row.pack(fill=tk.X, pady=(12, 0))
    saved_combo = ttk.Combobox(
        saved_row,
        textvariable=saved_var,
        width=36,
        state="readonly",
    )
    saved_combo.pack(side=tk.LEFT, fill=tk.X, expand=True)

    def _refresh_saved_list(select: Optional[str] = None) -> None:
        names = list_display_names()
        saved_combo["values"] = names
        if select and select in names:
            saved_var.set(select)
        elif not names:
            saved_var.set("")

    def _apply_saved(_event=None) -> None:
        name = saved_var.get().strip()
        if not name:
            return
        cfg = get_by_display_name(name)
        if not cfg:
            return
        error_var.set("")
        p = str(cfg.get("platform") or "sql").lower()
        platform_var.set("db2" if p == "db2" else "sql")
        label_var.set(str(cfg.get("row_label") or ""))
        srv = str(cfg.get("src_server") or cfg.get("server") or "")
        dbn = str(cfg.get("src_db") or cfg.get("database") or "")
        server_var.set(srv)
        db_var.set(dbn)
        host_var.set(srv)
        db2_db_var.set(str(cfg.get("catalog_database") or dbn))
        db2_user_var.set(str(cfg.get("src_user") or cfg.get("user") or ""))
        db2_pw_var.set(str(cfg.get("src_password") or cfg.get("password") or ""))
        db2_port_var.set(str(cfg.get("src_port") or cfg.get("port") or ""))
        user_var.set(str(cfg.get("src_user") or cfg.get("user") or ""))
        password_var.set(str(cfg.get("src_password") or cfg.get("password") or ""))
        auth = str(cfg.get("src_auth") or cfg.get("auth") or "windows").strip().lower()
        auth_label_var.set(AUTH_INTERNAL_TO_LABEL.get(auth, AUTH_CHOICES_SQL[0][0]))
        include_groups_var.set(
            str(cfg.get("include_db2_groups", "")).lower() in ("1", "true", "yes")
        )
        _show_panel()
        if platform_var.get() == "sql":
            _sql_auth_rows()
        if not edit_mode and dbn and platform_var.get() == "sql":
            _sql_db_names.clear()
            _sql_db_checked.clear()
            _sql_db_names.append(dbn)
            _sql_db_checked[dbn] = True
            _sql_rebuild_db_tree()
        if not edit_mode and dbn and platform_var.get() == "db2":
            _db2_db_names.clear()
            _db2_db_checked.clear()
            _db2_db_names.append(dbn)
            _db2_db_checked[dbn] = True
            _db2_rebuild_db_tree()

    def _delete_saved() -> None:
        name = saved_var.get().strip()
        if not name:
            return
        if not messagebox.askyesno("Remove saved", f"Remove “{name}” from your saved list?"):
            return
        if delete_by_display_name(name):
            saved_var.set("")
            _refresh_saved_list()

    saved_combo.bind("<<ComboboxSelected>>", _apply_saved)
    btns_saved = ttk.Frame(saved_row)
    btns_saved.pack(side=tk.LEFT, padx=(8, 0))
    ttk.Button(btns_saved, text="Load", width=6, command=_apply_saved).pack(side=tk.LEFT, padx=2)
    ttk.Button(btns_saved, text="Remove", width=8, command=_delete_saved).pack(side=tk.LEFT, padx=2)

    remember_var = tk.BooleanVar(value=True)
    ttk.Checkbutton(
        body,
        text="Remember when I click Add (updates the saved list)",
        variable=remember_var,
    ).pack(anchor=tk.W, pady=(8, 0))

    def _sql_connection_ok() -> Optional[Dict[str, str]]:
        server = server_var.get().strip()
        auth = AUTH_LABEL_TO_INTERNAL.get(auth_label_var.get(), "entra_mfa")
        user = user_var.get().strip()
        pw = password_var.get()
        if not server:
            error_var.set("Enter the server name.")
            return None
        if auth == "entra_mfa" and not user:
            error_var.set(
                "Enter your work email for cached MFA, or choose Azure CLI (az login)."
            )
            return None
        if auth == "sql" and (not user or not pw):
            error_var.set("Enter SQL login and password.")
            return None
        return {
            "platform": _sql_export_platform(server),
            "src_server": server,
            "src_auth": auth,
            "src_user": user,
            "src_password": pw if auth == "sql" else "",
            "src_db_type": "sqlserver",
            "src_port": "1433",
            "include_db2_groups": "no",
        }

    def _build_row_dicts() -> Optional[List[Dict[str, str]]]:
        error_var.set("")
        plat = platform_var.get()
        base_label = label_var.get().strip()
        if plat == "db2":
            host = host_var.get().strip()
            database = db2_db_var.get().strip()
            user = db2_user_var.get().strip()
            pw = db2_pw_var.get()
            port = db2_port_var.get().strip() or "50000"
            if not host:
                error_var.set("Enter the DB2 host.")
                return None
            if not user or not pw:
                error_var.set("Enter DB2 user and password.")
                return None
            try:
                int(port)
            except ValueError:
                error_var.set("Port must be a number.")
                return None
            if edit_mode:
                if not database:
                    error_var.set("Enter the database name.")
                    return None
                dbs = [database]
            else:
                dbs = _selected_db2_databases()
                if not dbs and database:
                    dbs = [database]
                if not dbs:
                    if not database:
                        error_var.set(
                            "Refresh list and tick database(s), or type one database name to add."
                        )
                        return None
                    return [
                        {
                            "row_label": base_label or host,
                            "platform": "db2",
                            "src_server": host,
                            "src_db": "",
                            "catalog_database": database,
                            "all_databases": "yes",
                            "src_auth": "sql",
                            "src_user": user,
                            "src_password": pw,
                            "src_db_type": "db2",
                            "src_port": port,
                            "include_db2_groups": "yes" if include_groups_var.get() else "no",
                        }
                    ]
            out_db2: List[Dict[str, str]] = []
            for db_name in dbs:
                out_db2.append(
                    {
                        "row_label": base_label or db_name,
                        "platform": "db2",
                        "src_server": host,
                        "src_db": db_name,
                        "catalog_database": database,
                        "src_auth": "sql",
                        "src_user": user,
                        "src_password": pw,
                        "src_db_type": "db2",
                        "src_port": port,
                        "include_db2_groups": "yes" if include_groups_var.get() else "no",
                    }
                )
            return out_db2
        base = _sql_connection_ok()
        if not base:
            return None
        if edit_mode:
            database = db_var.get().strip()
            if not database:
                error_var.set("Enter or choose a database name.")
                return None
            row = dict(base)
            row["row_label"] = base_label
            row["src_db"] = database
            return [row]
        dbs = _selected_sql_databases()
        if not dbs:
            row = dict(base)
            row["row_label"] = base_label or base["src_server"]
            row["src_db"] = ""
            row["all_databases"] = "yes"
            return [row]
        out: List[Dict[str, str]] = []
        for db_name in dbs:
            row = dict(base)
            row["src_db"] = db_name
            row["row_label"] = base_label or f"{db_name}"
            out.append(row)
        return out

    def _save_for_later() -> None:
        rows = _build_row_dicts()
        if not rows:
            return
        row = rows[0]
        if save_target(row):
            _refresh_saved_list()
            messagebox.showinfo("Saved", "This database was saved to “My saved databases”.")
        else:
            messagebox.showerror("Saved", "Could not save — try again.")

    save_for_later_row = ttk.Frame(body)
    save_for_later_row.pack(fill=tk.X, pady=(6, 0))
    ttk.Button(
        save_for_later_row,
        text="Save for later (without adding to list)",
        command=_save_for_later,
    ).pack(anchor=tk.W)

    def _layout_sql_fields() -> None:
        sign_row = 2
        sign_in_lbl.grid(row=sign_row, column=0, sticky=tk.W, **pad)
        auth_combo.grid(row=sign_row, column=1, sticky=tk.EW, **pad)
        auth = AUTH_LABEL_TO_INTERNAL.get(auth_label_var.get(), "entra_mfa")
        user_lbl.grid_remove()
        user_combo.grid_remove()
        pw_lbl.grid_remove()
        pw_entry.grid_remove()
        win_hint.grid_remove()
        base = sign_row + 1
        if auth == "windows":
            win_hint.config(text="Uses your current Windows account — no password.")
            win_hint.grid(row=base, column=0, columnspan=2, sticky=tk.W, padx=4, pady=2)
            db_row = base + 1
        elif auth == "azure_cli":
            win_hint.config(
                text="Uses your az login session (same as other tabs) — no password."
            )
            win_hint.grid(row=base, column=0, columnspan=2, sticky=tk.W, padx=4, pady=2)
            db_row = base + 1
        elif auth == "entra_mfa":
            user_lbl.config(text="Email")
            user_lbl.grid(row=base, column=0, sticky=tk.W, **pad)
            user_combo.grid(row=base, column=1, sticky=tk.EW, **pad)
            win_hint.config(
                text="Cached MFA like other tabs — no password. Prompt only if token expired."
            )
            win_hint.grid(row=base + 1, column=0, columnspan=2, sticky=tk.W, padx=4, pady=2)
            db_row = base + 2
        elif auth == "sql":
            user_lbl.config(text="SQL login")
            user_lbl.grid(row=base, column=0, sticky=tk.W, **pad)
            user_combo.grid(row=base, column=1, sticky=tk.EW, **pad)
            pw_lbl.grid(row=base + 1, column=0, sticky=tk.W, **pad)
            pw_entry.grid(row=base + 1, column=1, sticky=tk.EW, **pad)
            db_row = base + 2
        else:
            db_row = base + 1
        if edit_mode:
            sql_db_lbl.grid(row=db_row, column=0, sticky=tk.W, **pad)
            db_row_frame.grid(row=db_row, column=1, sticky=tk.EW, **pad)
            db_pick.grid_remove()
        else:
            sql_db_lbl.grid_remove()
            db_row_frame.grid_remove()
            db_pick.grid(row=db_row, column=0, columnspan=2, sticky=tk.EW, pady=(8, 0))
        canvas.after_idle(lambda: canvas.configure(scrollregion=canvas.bbox("all")))

    def _sql_auth_rows() -> None:
        _layout_sql_fields()

    def _show_panel() -> None:
        error_var.set("")
        plat = platform_var.get()
        sql_panel.pack_forget()
        db2_panel.pack_forget()
        if plat == "db2":
            db2_panel.pack(fill=tk.X)
            if edit_mode:
                db2_pick.grid_remove()
            else:
                db2_pick.grid(row=6, column=0, columnspan=2, sticky=tk.EW, pady=(8, 0))
        else:
            sql_panel.pack(fill=tk.X)
            server_hint.config(
                text="On-prem: sql01.corp.local  ·  Azure/MI: myserver.database.windows.net"
            )
            _sql_auth_rows()
        canvas.after_idle(lambda: canvas.configure(scrollregion=canvas.bbox("all")))

    def _on_auth_change(_event=None) -> None:
        if platform_var.get() != "db2":
            _sql_auth_rows()

    auth_combo.bind("<<ComboboxSelected>>", _on_auth_change)
    platform_var.trace_add("write", lambda *_: _show_panel())

    src_auth = str(initial.get("src_auth") or "entra_mfa").strip().lower()
    if platform_init == "db2":
        src_auth = "sql"
    auth_label_var.set(
        AUTH_INTERNAL_TO_LABEL.get(src_auth, AUTH_INTERNAL_TO_LABEL["entra_mfa"])
    )
    _refresh_server_combo_values()
    _refresh_user_combo_values()
    user_combo.bind("<Button-1>", lambda _e: _refresh_user_combo_values())
    server_combo.configure(postcommand=_refresh_server_combo_values)
    host_combo.configure(postcommand=_refresh_server_combo_values)
    _show_panel()
    _refresh_saved_list()
    def _refresh_saved_connection_names() -> None:
        saved_conn_combo["values"] = get_server_display_names()

    def _apply_saved_connection(_event=None) -> None:
        name = saved_conn_var.get().strip()
        if not name:
            return
        cfg = get_server_config(name)
        if not cfg:
            return
        error_var.set("")
        db_type = str(cfg.get("db_type") or "sqlserver").strip().lower()
        label_var.set(str(cfg.get("display_name") or cfg.get("server") or ""))
        if db_type == "db2":
            platform_var.set("db2")
            host = str(cfg.get("server") or "")
            host_var.set(host)
            server_var.set(host)
            db2_user_var.set(str(cfg.get("user") or ""))
            db2_pw_var.set(str(cfg.get("password") or ""))
            db2_port_var.set(str(cfg.get("port") or "50000"))
            database = str(cfg.get("database") or "")
            db2_db_var.set(database)
            db_var.set(database)
            saved_conn_var.set(str(cfg.get("display_name") or ""))
            _show_panel()
            if not edit_mode and database:
                _refresh_db2_database_list()
            return
        platform_var.set("sql")
        server = str(cfg.get("server") or "")
        server_var.set(server)
        db_var.set(str(cfg.get("database") or ""))
        user_var.set(str(cfg.get("user") or ""))
        password_var.set(str(cfg.get("password") or ""))
        auth = str(cfg.get("auth") or "entra_mfa")
        auth_label_var.set(AUTH_INTERNAL_TO_LABEL.get(auth, AUTH_CHOICES_SQL[0][0]))
        _show_panel()
        if not edit_mode and server:
            _refresh_sql_database_list()

    saved_conn_btns = ttk.Frame(saved_conn_row)
    saved_conn_btns.pack(side=tk.LEFT, padx=(8, 0))
    ttk.Button(saved_conn_btns, text="Load", width=8, command=_apply_saved_connection).pack(
        side=tk.LEFT, padx=2
    )
    saved_conn_combo.bind("<<ComboboxSelected>>", _apply_saved_connection)
    _refresh_saved_connection_names()

    if not edit_mode and platform_init == "db2" and (initial.get("src_db") or ""):
        pre = str(initial.get("src_db") or "").strip()
        if pre:
            _db2_db_names.append(pre)
            _db2_db_checked[pre] = True
            _db2_rebuild_db_tree()
    if not edit_mode and platform_init != "db2" and (initial.get("src_db") or ""):
        pre = str(initial.get("src_db") or "").strip()
        if pre:
            _sql_db_names.append(pre)
            _sql_db_checked[pre] = True
            _sql_rebuild_db_tree()

    def _ok() -> None:
        rows = _build_row_dicts()
        if not rows:
            return
        if remember_var.get():
            if save_target(rows[0]):
                _refresh_saved_list()
        results.extend(rows)
        dlg.destroy()

    ttk.Button(btn_row, text="Cancel", command=dlg.destroy, width=10).pack(side=tk.RIGHT, padx=4)
    ttk.Button(btn_row, text=ok_label, command=_ok, width=10).pack(side=tk.RIGHT)

    dlg.wait_window()
    if not results:
        return None
    if edit_mode or len(results) == 1:
        return results[0]
    return results