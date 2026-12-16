# Author: Satish Chauhan
"""
Subprocess helpers that suppress console windows on Windows.

When a PyInstaller-built GUI app (console=False) spawns a subprocess,
Windows opens a visible cmd.exe window for each call unless CREATE_NO_WINDOW
is passed via creationflags (Popen) or startupinfo (run/Popen).

This module provides drop-in wrappers that do this automatically.
"""

from __future__ import annotations

import subprocess
import sys
from typing import Any, List

_IS_WINDOWS = sys.platform.startswith("win")
_CREATE_NO_WINDOW = 0x08000000 if _IS_WINDOWS else 0


def _startupinfo() -> Any:
    """Return a STARTUPINFO that hides the console, or None on non-Windows."""
    if not _IS_WINDOWS:
        return None
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = 0  # SW_HIDE
    return si


def apply_hidden_window_kwargs(kwargs: dict[str, Any], *, allow_console: bool = False) -> None:
    """Merge CREATE_NO_WINDOW + SW_HIDE into subprocess kwargs (unless console requested)."""
    if not _IS_WINDOWS or allow_console:
        return
    flags = int(kwargs.get("creationflags") or 0)
    if flags & subprocess.CREATE_NEW_CONSOLE:
        return
    kwargs["creationflags"] = flags | _CREATE_NO_WINDOW
    if kwargs.get("startupinfo") is None:
        kwargs["startupinfo"] = _startupinfo()


def powershell_hidden_argv(
    *tail: str,
    encoded_command: str = "",
) -> List[str]:
    """Argv for powershell.exe that does not show a console window."""
    args: List[str] = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-WindowStyle",
        "Hidden",
    ]
    if encoded_command:
        args.extend(["-EncodedCommand", encoded_command])
    else:
        args.extend(tail)
    return args


def run_silent(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess:
    """subprocess.run() that never flashes a console window on Windows."""
    apply_hidden_window_kwargs(kwargs)
    return subprocess.run(*args, **kwargs)


def popen_silent(*args: Any, **kwargs: Any) -> subprocess.Popen:
    """subprocess.Popen() that never flashes a console window on Windows."""
    apply_hidden_window_kwargs(kwargs)
    return subprocess.Popen(*args, **kwargs)
