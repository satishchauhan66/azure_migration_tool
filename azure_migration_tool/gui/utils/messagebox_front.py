# Author: Satish Chauhan
"""Keep tkinter message boxes and file dialogs above the main application on Windows."""

from __future__ import annotations

import tkinter as tk
import tkinter.filedialog as _filedialog
import tkinter.messagebox as _messagebox
from typing import Any, Callable, TypeVar

F = TypeVar("F", bound=Callable[..., Any])

_INSTALLED_FOR: tk.Misc | None = None


def bring_toplevel_forward(widget: tk.Misc | None) -> None:
    if widget is None:
        return
    try:
        top = widget.winfo_toplevel()
        try:
            top.deiconify()
        except tk.TclError:
            pass
        top.lift()
        top.attributes("-topmost", True)
        top.update_idletasks()
        top.focus_force()
    except tk.TclError:
        pass


def release_topmost(widget: tk.Misc | None) -> None:
    if widget is None:
        return
    try:
        widget.winfo_toplevel().attributes("-topmost", False)
    except tk.TclError:
        pass


def _wrap_messagebox(root: tk.Tk, fn: F) -> F:
    def wrapper(title: Any = None, message: Any = None, *args: Any, **options: Any) -> Any:
        parent = options.pop("parent", None) or root
        options["parent"] = parent
        bring_toplevel_forward(parent)
        try:
            if args:
                return fn(title, message, *args, **options)
            return fn(title, message, **options)
        finally:
            release_topmost(root)

    return wrapper  # type: ignore[return-value]


def _wrap_filedialog(root: tk.Tk, fn: F) -> F:
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        parent = kwargs.pop("parent", None) or root
        kwargs["parent"] = parent
        bring_toplevel_forward(parent)
        try:
            return fn(*args, **kwargs)
        finally:
            release_topmost(root)

    return wrapper  # type: ignore[return-value]


def install_dialog_frontmost(root: tk.Tk) -> None:
    """Patch tkinter messagebox/filedialog so modals stay on top of the main window."""
    global _INSTALLED_FOR
    if _INSTALLED_FOR is root:
        return
    _INSTALLED_FOR = root

    for name in (
        "showinfo",
        "showwarning",
        "showerror",
        "askokcancel",
        "askyesno",
        "askyesnocancel",
        "askretrycancel",
    ):
        orig = getattr(_messagebox, name)
        setattr(_messagebox, name, _wrap_messagebox(root, orig))

    for name in (
        "askopenfilename",
        "asksaveasfilename",
        "askdirectory",
        "askopenfilenames",
    ):
        orig = getattr(_filedialog, name)
        setattr(_filedialog, name, _wrap_filedialog(root, orig))