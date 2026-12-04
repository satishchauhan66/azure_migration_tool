# Author: Satish Chauhan
"""Run work on the Tk main thread (required for WAM / ODBC interactive Entra sign-in)."""

from __future__ import annotations

import threading
from typing import Any, Callable, TypeVar

T = TypeVar("T")


def run_on_main_thread(root, func: Callable[[], T], *, timeout: float = 300) -> T:
    """Call ``func`` on the Tk main thread; block the caller until done or ``timeout`` seconds."""
    if threading.current_thread() is threading.main_thread():
        return func()

    box: dict[str, Any] = {}
    done = threading.Event()

    def wrapper() -> None:
        try:
            box["result"] = func()
        except BaseException as exc:  # noqa: BLE001
            box["error"] = exc
        finally:
            done.set()

    try:
        root.after(0, wrapper)
    except Exception as exc:
        raise RuntimeError(f"Could not schedule on UI thread: {exc}") from exc

    if not done.wait(timeout=timeout):
        raise TimeoutError("Timed out waiting for UI thread (sign-in may still be open).")
    if "error" in box:
        raise box["error"]
    return box["result"]