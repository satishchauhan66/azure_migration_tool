# Author: S@tish Chauhan

"""
Server configuration manager for saving and loading server connection details.
"""

import json
import os
import shutil
from pathlib import Path
from typing import List, Dict, Optional
import logging

logger = logging.getLogger(__name__)

_LEGACY_CONFIG_DIR = Path.home() / ".azure_migration_tool"
_MIGRATE_FILENAMES = (
    "saved_servers.json",
    "input_history.json",
    "saved_database_inventory.json",
    "prerequisite_profiles.json",
    "prerequisite_blob_presets.json",
    "scheduled_migration.json",
)


def _resolve_config_dir() -> Path:
    """Same user settings root as blob/org/environment profiles (APPDATA on Windows)."""
    if os.name == "nt":
        base = Path(os.environ.get("APPDATA", os.path.expanduser("~"))) / "AzureMigrationTool"
    else:
        base = Path(os.path.expanduser("~")) / ".azure_migration_tool"
    return base


def _migrate_legacy_config_files(target: Path) -> None:
    legacy = _LEGACY_CONFIG_DIR
    try:
        if legacy.resolve() == target.resolve() or not legacy.is_dir():
            return
    except OSError:
        return
    target.mkdir(parents=True, exist_ok=True)
    for name in _MIGRATE_FILENAMES:
        src = legacy / name
        dst = target / name
        if not src.is_file() or dst.exists():
            continue
        try:
            shutil.copy2(src, dst)
            logger.info("Migrated user config %s -> %s", src, dst)
        except OSError as exc:
            logger.warning("Could not migrate %s: %s", src, exc)


# Configuration file location (in user's app data directory)
CONFIG_DIR = _resolve_config_dir()
CONFIG_FILE = CONFIG_DIR / "saved_servers.json"
_migrate_legacy_config_files(CONFIG_DIR)


def ensure_config_dir():
    """Ensure the configuration directory exists."""
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    _migrate_legacy_config_files(CONFIG_DIR)


def load_saved_servers() -> List[Dict]:
    """
    Load saved server configurations from JSON file.
    
    Returns:
        List of server configuration dictionaries
    """
    ensure_config_dir()
    
    if not CONFIG_FILE.exists():
        return []
    
    paths_to_read = [CONFIG_FILE]
    legacy_file = _LEGACY_CONFIG_DIR / "saved_servers.json"
    try:
        if legacy_file.is_file() and legacy_file.resolve() != CONFIG_FILE.resolve():
            paths_to_read.append(legacy_file)
    except OSError:
        pass

    merged: List[Dict] = []
    seen_keys: set = set()
    for path in paths_to_read:
        if not path.exists():
            continue
        try:
            with open(path, "r", encoding="utf-8") as f:
                servers = json.load(f)
            if not isinstance(servers, list):
                continue
            for srv in servers:
                if not isinstance(srv, dict):
                    continue
                key = (
                    (srv.get("display_name") or "").strip().casefold(),
                    (srv.get("server") or "").strip().casefold(),
                    (srv.get("auth") or "").strip().casefold(),
                    (srv.get("user") or "").strip().casefold(),
                )
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                merged.append(srv)
        except Exception as e:
            logger.error("Error loading saved servers from %s: %s", path, e)
    return merged


def _normalize_db_type(db_type: Optional[str]) -> str:
    return (db_type or "sqlserver").strip().lower()


def _server_entries_match(
    srv: Dict,
    *,
    server: str,
    auth: str,
    user: str,
    db_type: Optional[str],
    port: Optional[str] = None,
    database: Optional[str] = None,
    schema: Optional[str] = None,
) -> bool:
    """True when an existing saved row is the same connection profile."""
    t = _normalize_db_type(db_type)
    st = _normalize_db_type(srv.get("db_type"))
    if st != t:
        return False
    if (srv.get("server") or "").strip() != (server or "").strip():
        return False
    if (srv.get("user") or "").strip() != (user or "").strip():
        return False
    if t in ("db2", "mysql", "mariadb"):
        return (
            str(srv.get("port") or "").strip() == str(port or "").strip()
            and (srv.get("database") or "").strip() == (database or "").strip()
            and (srv.get("schema") or "").strip() == (schema or "").strip()
        )
    return (srv.get("auth") or "").strip() == (auth or "").strip()


def save_server_config(
    server: str,
    auth: str,
    user: str,
    password: str,
    display_name: Optional[str] = None,
    db_type: Optional[str] = None,
    port: Optional[str] = None,
    database: Optional[str] = None,
    schema: Optional[str] = None,
    entra_login: Optional[str] = None,
) -> bool:
    """
    Save a server configuration.
    
    Args:
        server: Server name/address
        auth: Authentication type (entra_mfa, entra_password, sql, windows)
        user: Username
        password: Password (will be stored, consider encryption for production)
        display_name: Optional display name for the server
        db_type: Database type (sqlserver or db2)
        port: Port number (especially for DB2)
        database: Database name
        schema: Schema name (especially for DB2)
        entra_login: Optional MySQL group or alias, separate from the work email
    
    Returns:
        True if saved successfully, False otherwise
    """
    ensure_config_dir()
    
    try:
        servers = load_saved_servers()
        
        existing_index = None
        for idx, srv in enumerate(servers):
            if _server_entries_match(
                srv,
                server=server,
                auth=auth,
                user=user,
                db_type=db_type,
                port=port,
                database=database,
                schema=schema,
            ):
                existing_index = idx
                break
        
        # Create server config
        server_config = {
            'server': server,
            'auth': auth,
            'user': user,
            'password': password,  # Note: In production, consider encrypting this
            'display_name': display_name or f"{server} ({auth})",
            'db_type': db_type or 'sqlserver',
            'port': port or '',
            'database': database or '',
            'schema': schema or ''
        }
        auth_l = (auth or "").strip().lower()
        db_l = (db_type or "").strip().lower()
        if "@" in (user or "") and auth_l in (
            "entra_mfa",
            "azure_cli",
            "device_code",
        ) and db_l in ("mysql", "mariadb"):
            server_config["entra_user"] = (user or "").strip()
            if entra_login:
                server_config["entra_login"] = entra_login.strip()
        
        if existing_index is not None:
            # Update existing
            servers[existing_index] = server_config
        else:
            # Add new
            servers.append(server_config)
        
        # Save to file
        with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
            json.dump(servers, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Saved server configuration: {server} ({auth}) - db_type: {db_type}, database: {database}, schema: {schema}")
        return True
        
    except Exception as e:
        logger.error(f"Error saving server configuration: {e}")
        return False


def delete_server_config_by_display_name(display_name: str) -> bool:
    """Delete a saved server by its display name (dropdown label)."""
    try:
        servers = load_saved_servers()
        original_count = len(servers)
        servers = [
            srv for srv in servers
            if (srv.get("display_name") or "") != (display_name or "")
        ]
        if len(servers) < original_count:
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(servers, f, indent=2, ensure_ascii=False)
            logger.info("Deleted server configuration: %s", display_name)
            return True
        logger.warning("Server configuration not found: %s", display_name)
        return False
    except Exception as e:
        logger.error("Error deleting server configuration: %s", e)
        return False


def delete_server_config(server: str, auth: str, user: str) -> bool:
    """
    Delete a server configuration (SQL Server style match on server/auth/user).
    
    Args:
        server: Server name/address
        auth: Authentication type
        user: Username
    
    Returns:
        True if deleted successfully, False otherwise
    """
    try:
        servers = load_saved_servers()
        
        # Find and remove the server
        original_count = len(servers)
        servers = [
            srv for srv in servers
            if not (
                srv.get('server') == server
                and srv.get('auth') == auth
                and srv.get('user') == user
                and _normalize_db_type(srv.get("db_type")) == "sqlserver"
            )
        ]
        
        if len(servers) < original_count:
            # Save updated list
            with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
                json.dump(servers, f, indent=2, ensure_ascii=False)
            logger.info(f"Deleted server configuration: {server} ({auth})")
            return True
        else:
            logger.warning(f"Server configuration not found: {server} ({auth})")
            return False
            
    except Exception as e:
        logger.error(f"Error deleting server configuration: {e}")
        return False


def get_server_display_names() -> List[str]:
    """
    Get list of display names for saved servers.
    
    Returns:
        List of display names
    """
    servers = load_saved_servers()
    return [srv.get('display_name', f"{srv.get('server')} ({srv.get('auth')})") for srv in servers]


def get_server_config(display_name: str) -> Optional[Dict]:
    """
    Get server configuration by display name.
    
    Args:
        display_name: Display name of the server
    
    Returns:
        Server configuration dictionary or None if not found
    """
    servers = load_saved_servers()
    for srv in servers:
        if srv.get('display_name') == display_name:
            return srv
    return None


def resolve_server_config(selection: str) -> Optional[Dict]:
    """Match saved profile by display name, hostname, or exact server field."""
    needle = (selection or "").strip()
    if not needle:
        return None
    hit = get_server_config(needle)
    if hit:
        return dict(hit)
    key = needle.casefold()
    for srv in load_saved_servers():
        dn = (srv.get("display_name") or "").strip()
        host = (srv.get("server") or "").strip()
        if dn and dn.casefold() == key:
            return dict(srv)
        if host and host.casefold() == key:
            return dict(srv)
    return None


def find_saved_config_for_server_database(
    server: str,
    database: str,
) -> Optional[Dict]:
    """Best saved row for this host + database (or host-only if database empty)."""
    host_key = (server or "").strip().casefold()
    db_key = (database or "").strip().casefold()
    if not host_key:
        return None
    host_only: Optional[Dict] = None
    for srv in load_saved_servers():
        if (srv.get("server") or "").strip().casefold() != host_key:
            continue
        saved_db = (srv.get("database") or "").strip().casefold()
        if db_key and saved_db == db_key:
            return dict(srv)
        if not saved_db and host_only is None:
            host_only = dict(srv)
    return host_only


def list_saved_databases_for_server(server: str) -> List[str]:
    """Database names from saved profiles for this host (deduped, order preserved)."""
    host_key = (server or "").strip().casefold()
    if not host_key:
        return []
    seen: set[str] = set()
    out: List[str] = []
    for srv in load_saved_servers():
        if (srv.get("server") or "").strip().casefold() != host_key:
            continue
        db = (srv.get("database") or "").strip()
        if not db:
            continue
        dk = db.casefold()
        if dk in seen:
            continue
        seen.add(dk)
        out.append(db)
    return out
