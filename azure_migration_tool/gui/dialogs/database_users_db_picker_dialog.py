# Author: Satish Chauhan
"""Pick which databases to include before exporting user/privilege inventory."""

from __future__ import annotations

import tkinter as tk
from tkinter import ttk
from typing import List, Optional, Sequence

_CHECKED = "\u2611"
_UNCHECKED = "\u2610"


def open_database_users_db_picker_dialog(
    parent: tk.Misc,
    *,
    title: str,
    server: str,
    database_names: Sequence[str],
    preselected: Optional[Sequence[str]] = None,
) -> Optional[List[str]]:
    """Return selected database names, or None if cancelled."""
    names = [str(n).strip() for n in database_names if str(n).strip()]
    if not names:
        return []
    pre = {str(x).strip().casefold() for x in (preselected or [])}

    dlg = tk.Toplevel(parent)
    dlg.title(title)
    dlg.transient(parent.winfo_toplevel())
    dlg.grab_set()

    result: Optional[List[str]] = None
    checked: dict[str, bool] = {
        n: (not pre or n.casefold() in pre) for n in names
    }

    frame = ttk.Frame(dlg, padding=10)
    frame.pack(fill=tk.BOTH, expand=True)

    ttk.Label(
        frame,
        text=f"Host: {server}\nTick databases to export (schemas + privileges to master.csv):",
        justify=tk.LEFT,
    ).pack(anchor=tk.W)

    filter_var = tk.StringVar()
    filter_row = ttk.Frame(frame)
    filter_row.pack(fill=tk.X, pady=(8, 4))
    ttk.Label(filter_row, text="Filter:").pack(side=tk.LEFT)
    ttk.Entry(filter_row, textvariable=filter_var, width=36).pack(
        side=tk.LEFT, padx=(6, 0), fill=tk.X, expand=True
    )

    list_frame = ttk.Frame(frame)
    list_frame.pack(fill=tk.BOTH, expand=True)
    sb = ttk.Scrollbar(list_frame)
    tree = ttk.Treeview(
        list_frame,
        columns=("check", "database"),
        show="headings",
        height=min(14, max(6, len(names))),
        yscrollcommand=sb.set,
    )
    tree.heading("check", text="")
    tree.heading("database", text="Database")
    tree.column("check", width=28, anchor=tk.CENTER, stretch=False)
    tree.column("database", width=320, anchor=tk.W)
    sb.config(command=tree.yview)
    tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    sb.pack(side=tk.RIGHT, fill=tk.Y)

    sel_var = tk.StringVar()

    def _update_label() -> None:
        n = sum(1 for name in names if checked.get(name))
        sel_var.set(f"{n} of {len(names)} selected")

    def _rebuild() -> None:
        q = (filter_var.get() or "").strip().lower()
        for item in tree.get_children():
            tree.delete(item)
        for name in names:
            if q and q not in name.lower():
                continue
            mark = _CHECKED if checked.get(name) else _UNCHECKED
            tree.insert("", tk.END, values=(mark, name))
        _update_label()

    def _on_click(event: tk.Event) -> None:
        if tree.identify_region(event.x, event.y) != "cell":
            return
        item = tree.identify_row(event.y)
        if not item:
            return
        vals = tree.item(item, "values")
        if len(vals) < 2:
            return
        db_name = str(vals[1])
        checked[db_name] = not checked.get(db_name)
        _rebuild()

    tree.bind("<Button-1>", _on_click)
    filter_var.trace_add("write", lambda *_: _rebuild())

    def _select_all() -> None:
        for name in names:
            checked[name] = True
        _rebuild()

    def _clear_all() -> None:
        for name in names:
            checked[name] = False
        _rebuild()

    ttk.Label(frame, textvariable=sel_var).pack(anchor=tk.W, pady=(4, 0))
    btn_row = ttk.Frame(frame)
    btn_row.pack(fill=tk.X, pady=(6, 0))
    ttk.Button(btn_row, text="Select all", width=10, command=_select_all).pack(side=tk.LEFT)
    ttk.Button(btn_row, text="Clear all", width=10, command=_clear_all).pack(side=tk.LEFT, padx=(6, 0))

    err_var = tk.StringVar()
    ttk.Label(frame, textvariable=err_var, foreground="red").pack(anchor=tk.W, pady=(6, 0))

    actions = ttk.Frame(frame)
    actions.pack(fill=tk.X, pady=(10, 0))

    def _cancel() -> None:
        nonlocal result
        result = None
        dlg.destroy()

    def _ok() -> None:
        nonlocal result
        picked = [n for n in names if checked.get(n)]
        if not picked:
            err_var.set("Select at least one database.")
            return
        result = picked
        dlg.destroy()

    ttk.Button(actions, text="Cancel", command=_cancel).pack(side=tk.RIGHT, padx=(4, 0))
    ttk.Button(actions, text="OK", command=_ok).pack(side=tk.RIGHT)

    _rebuild()
    dlg.geometry("420x420")
    dlg.wait_window()
    return result