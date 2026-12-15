# Author: Satish Chauhan
"""Saved database targets for Tools > Database users."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

try:
    from gui.utils.server_config import CONFIG_DIR, ensure_config_dir
except ImportError:
    from azure_migration_tool.gui.utils.server_config import CONFIG_DIR, ensure_config_dir

INVENTORY_FILE = CONFIG_DIR / "saved_database_inventory.json"

PLATFORM_SHORT = {
    "sqlserver": "SQL",
    "azure_mi": "Azure MI",
    "db2": "DB2",
}


def _display_name(entry: Dict[str, Any]) -> str:
    custom = (entry.get("row_label") or "").strip()
    if custom:
        return custom
    plat = PLATFORM_SHORT.get(entry.get("platform", ""), entry.get("platform", ""))
    server = entry.get("src_server") or entry.get("server") or "?"
    db = entry.get("src_db") or entry.get("database") or "?"
    return f"{plat} — {db} ({server})"


def load_all() -> List[Dict[str, Any]]:
    ensure_config_dir()
    if not INVENTORY_FILE.exists():
        return []
    try:
        with INVENTORY_FILE.open(encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, list) else []
    except Exception as exc:
        logger.error("Error loading saved database inventory: %s", exc)
        return []


def list_display_names() -> List[str]:
    return [_display_name(e) for e in load_all()]


def get_by_display_name(name: str) -> Optional[Dict[str, Any]]:
    for entry in load_all():
        if _display_name(entry) == name:
            return _normalize_inventory_entry(entry)
    return None


def _normalize_inventory_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """Map legacy/alternate keys to src_* fields used by the dialog."""
    row = dict(entry)
    row.setdefault("src_server", row.get("server") or "")
    row.setdefault("src_db", row.get("database") or row.get("db") or "")
    row.setdefault("src_user", row.get("user") or "")
    row.setdefault("src_password", row.get("password") or "")
    row.setdefault("src_auth", row.get("auth") or "windows")
    plat = str(row.get("platform") or "sql").lower()
    if plat in ("sqlserver", "azure_mi"):
        row["platform"] = "sql"
    return row


def _match_key(entry: Dict[str, Any]) -> tuple:
    return (
        str(entry.get("platform") or ""),
        str(entry.get("src_server") or "").strip().lower(),
        str(entry.get("src_db") or "").strip().lower(),
    )


def save_target(entry: Dict[str, Any]) -> bool:
    """Upsert by platform + server + database."""
    ensure_config_dir()
    entry = {k: v for k, v in entry.items() if v is not None}
    try:
        rows = load_all()
        key = _match_key(entry)
        idx = next((i for i, r in enumerate(rows) if _match_key(r) == key), None)
        if idx is not None:
            rows[idx] = entry
        else:
            rows.append(entry)
        with INVENTORY_FILE.open("w", encoding="utf-8") as fh:
            json.dump(rows, fh, indent=2, ensure_ascii=False)
        return True
    except Exception as exc:
        logger.error("Error saving database inventory: %s", exc)
        return False


def delete_by_display_name(name: str) -> bool:
    try:
        rows = load_all()
        new_rows = [r for r in rows if _display_name(r) != name]
        if len(new_rows) == len(rows):
            return False
        with INVENTORY_FILE.open("w", encoding="utf-8") as fh:
            json.dump(new_rows, fh, indent=2, ensure_ascii=False)
        return True
    except Exception as exc:
        logger.error("Error deleting database inventory: %s", exc)
        return False