# Author: Satish Chauhan
"""Checkbox tree: source database → editable target name (MI PITR bulk style)."""

from __future__ import annotations

import tkinter as tk
from tkinter import ttk
from typing import Dict, List, Optional, Tuple


_CHECKED = "\u2611"
_UNCHECKED = "\u2610"


class SourceTargetDbMappingFrame(ttk.LabelFrame):
    """Tick source databases and edit destination names before adding rows."""

    def __init__(self, parent: tk.Misc, *, title: str = "Source databases → destination names") -> None:
        super().__init__(parent, text=title, padding=8)
        self._db_names: List[str] = []
        self._db_checked: Dict[str, bool] = {}
        self._db_targets: Dict[str, str] = {}

        self._edit_entry: Optional[ttk.Entry] = None
        self._edit_item: Optional[str] = None

        filter_row = ttk.Frame(self)
        filter_row.pack(fill=tk.X, pady=(0, 6))
        ttk.Label(filter_row, text="Filter:").pack(side=tk.LEFT, padx=(0, 6))
        self.filter_var = tk.StringVar()
        ttk.Entry(filter_row, textvariable=self.filter_var, width=40).pack(
            side=tk.LEFT, fill=tk.X, expand=True
        )
        self.count_var = tk.StringVar(value="")
        ttk.Label(filter_row, textvariable=self.count_var).pack(side=tk.LEFT, padx=(8, 0))
        self.filter_var.trace_add("write", lambda *_: self._refresh_tree())

        inner = ttk.Frame(self)
        inner.pack(fill=tk.BOTH, expand=True)
        sb = ttk.Scrollbar(inner)
        self.tree = ttk.Treeview(
            inner,
            columns=("check", "source", "target"),
            show="headings",
            selectmode="extended",
            height=8,
            yscrollcommand=sb.set,
        )
        self.tree.heading("check", text="\u2713")
        self.tree.heading("source", text="Source database")
        self.tree.heading("target", text="Destination database (double-click to edit)")
        self.tree.column("check", width=32, anchor=tk.CENTER, stretch=False)
        self.tree.column("source", width=200, anchor=tk.W)
        self.tree.column("target", width=220, anchor=tk.W)
        sb.config(command=self.tree.yview)
        self.tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        sb.pack(side=tk.RIGHT, fill=tk.Y)
        self.tree.bind("<Button-1>", self._on_tree_click)
        self.tree.bind("<Double-1>", self._on_tree_double_click)

        btn_row = ttk.Frame(self)
        btn_row.pack(fill=tk.X, pady=(6, 0))
        ttk.Button(btn_row, text="Select all visible", command=self.select_all_visible).pack(
            side=tk.LEFT, padx=(0, 6)
        )
        ttk.Button(btn_row, text="Clear selection", command=self.clear_selection).pack(side=tk.LEFT)

        naming = ttk.Frame(self)
        naming.pack(fill=tk.X, pady=(8, 0))
        self.naming_mode_var = tk.StringVar(value="same")
        ttk.Radiobutton(
            naming, text="Same name", variable=self.naming_mode_var, value="same"
        ).grid(row=0, column=0, sticky=tk.W, padx=2)
        ttk.Radiobutton(
            naming, text="Prefix:", variable=self.naming_mode_var, value="prefix"
        ).grid(row=1, column=0, sticky=tk.W, padx=2)
        self.name_prefix_var = tk.StringVar()
        ttk.Entry(naming, textvariable=self.name_prefix_var, width=28).grid(
            row=1, column=1, sticky=tk.W, padx=4
        )
        ttk.Radiobutton(
            naming, text="Suffix:", variable=self.naming_mode_var, value="suffix"
        ).grid(row=2, column=0, sticky=tk.W, padx=2)
        self.name_suffix_var = tk.StringVar()
        ttk.Entry(naming, textvariable=self.name_suffix_var, width=28).grid(
            row=2, column=1, sticky=tk.W, padx=4
        )
        ttk.Button(naming, text="Apply to all rows", command=self.apply_naming_to_all).grid(
            row=3, column=0, sticky=tk.W, padx=2, pady=(4, 0)
        )

    def set_databases(self, names: List[str], *, preselect: bool = False) -> None:
        """Replace the database list (e.g. after Refresh on source server)."""
        self._cancel_edit()
        clean = sorted({(n or "").strip() for n in names if (n or "").strip()})
        prev_checked = set(n for n, on in self._db_checked.items() if on)
        self._db_names = clean
        self._db_checked = {n: (n in prev_checked) for n in clean}
        if preselect and clean:
            for n in clean:
                self._db_checked[n] = True
        for n in clean:
            if n not in self._db_targets:
                self._db_targets[n] = self._target_name_for(n)
        self._refresh_tree()

    def apply_naming_to_all(self) -> None:
        self._cancel_edit()
        for name in self._db_names:
            self._db_targets[name] = self._target_name_for(name)
        self._refresh_tree()

    def select_all_visible(self) -> None:
        for name in self._filtered_names():
            self._db_checked[name] = True
        self._refresh_tree()

    def clear_selection(self) -> None:
        for name in self._db_names:
            self._db_checked[name] = False
        self._refresh_tree()

    def get_checked_pairs(self) -> List[Tuple[str, str]]:
        """Return (source_db, dest_db) for every ticked row (or highlighted row if none ticked)."""
        seen: set[str] = set()
        pairs: List[Tuple[str, str]] = []

        def _add(src_raw: str, tgt_raw: str = "") -> None:
            src = (src_raw or "").strip()
            if not src or src in seen:
                return
            seen.add(src)
            tgt = (tgt_raw or self._db_targets.get(src) or self._target_name_for(src) or "").strip()
            pairs.append((src, tgt or src))

        for name in self._db_names:
            if self._db_checked.get(name):
                _add(name)

        if pairs:
            return pairs

        for item in self.tree.selection():
            src = self.tree.set(item, "source")
            tgt = self.tree.set(item, "target")
            _add(src, tgt)

        return pairs

    def _target_name_for(self, src_db: str) -> str:
        mode = self.naming_mode_var.get()
        if mode == "prefix":
            return (self.name_prefix_var.get() or "") + src_db
        if mode == "suffix":
            return src_db + (self.name_suffix_var.get() or "")
        return src_db

    def _filtered_names(self) -> List[str]:
        q = (self.filter_var.get() or "").strip().lower()
        if not q:
            return list(self._db_names)
        return [d for d in self._db_names if q in d.lower()]

    def _update_count_label(self) -> None:
        total = len(self._db_names)
        visible = len(self._filtered_names())
        selected = sum(1 for n in self._db_names if self._db_checked.get(n))
        if (self.filter_var.get() or "").strip():
            text = f"Showing {visible} of {total} · {selected} selected"
        elif total:
            text = f"{total} database(s) · {selected} selected"
        else:
            text = "Load databases from source server"
        self.count_var.set(text)

    def _refresh_tree(self) -> None:
        self._cancel_edit()
        for item in self.tree.get_children():
            self.tree.delete(item)
        for name in self._filtered_names():
            mark = _CHECKED if self._db_checked.get(name) else _UNCHECKED
            tgt = self._db_targets.get(name) or self._target_name_for(name)
            self.tree.insert("", tk.END, values=(mark, name, tgt))
        self._update_count_label()

    def _on_tree_click(self, event: tk.Event) -> Optional[str]:
        if self.tree.identify_region(event.x, event.y) != "cell":
            return None
        if self.tree.identify_column(event.x) != "#1":
            return None
        item = self.tree.identify_row(event.y)
        if not item:
            return None
        src = (self.tree.set(item, "source") or "").strip()
        new_checked = self.tree.set(item, "check") != _CHECKED
        self.tree.set(item, "check", _CHECKED if new_checked else _UNCHECKED)
        if src:
            self._db_checked[src] = new_checked
            self._update_count_label()
        return "break"

    def _on_tree_double_click(self, event: tk.Event) -> Optional[str]:
        if self.tree.identify_region(event.x, event.y) != "cell":
            return None
        if self.tree.identify_column(event.x) != "#3":
            return None
        item = self.tree.identify_row(event.y)
        if not item:
            return None
        self._begin_edit_target(item)
        return "break"

    def _begin_edit_target(self, item: str) -> None:
        self._cancel_edit()
        bbox = self.tree.bbox(item, "target")
        if not bbox:
            return
        x, y, w, h = bbox
        entry = ttk.Entry(self.tree)
        entry.insert(0, self.tree.set(item, "target"))
        entry.select_range(0, tk.END)
        entry.focus_set()
        entry.place(x=x, y=y, width=w, height=h)
        entry.bind("<Return>", lambda e: self._commit_edit())
        entry.bind("<Escape>", lambda e: self._cancel_edit())
        entry.bind("<FocusOut>", lambda e: self._commit_edit())
        self._edit_entry = entry
        self._edit_item = item

    def _commit_edit(self) -> None:
        if self._edit_entry is None or self._edit_item is None:
            return
        try:
            new_value = self._edit_entry.get()
            if self.tree.exists(self._edit_item):
                self.tree.set(self._edit_item, "target", new_value)
                src = (self.tree.set(self._edit_item, "source") or "").strip()
                if src:
                    self._db_targets[src] = new_value
        finally:
            self._destroy_editor()

    def _cancel_edit(self) -> None:
        self._destroy_editor()

    def _destroy_editor(self) -> None:
        entry = self._edit_entry
        self._edit_entry = None
        self._edit_item = None
        if entry is not None:
            try:
                entry.destroy()
            except tk.TclError:
                pass