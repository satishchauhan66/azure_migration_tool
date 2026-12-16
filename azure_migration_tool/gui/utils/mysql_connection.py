# Author: S@tish Ch@uhan

"""
MySQL / MariaDB connections for the GUI (MariaDB Connector/Python, pymysql fallback).
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

MYSQL_ENTRA_AUTHS = frozenset({"entra_mfa", "azure_cli", "device_code"})


def _is_azure_mysql_host(host: str) -> bool:
    return "mysql.database.azure.com" in (host or "").strip().lower()


def _looks_like_windows_sam_name(name: str) -> bool:
    """True for short local ids (e.g. chauhs); false for Entra group / AAD principal names."""
    n = (name or "").strip()
    if not n or "@" in n:
        return False
    if "\\" in n:
        return True
    if "-" in n or "_" in n or "." in n:
        return False
    if len(n) > 20:
        return False
    return bool(re.fullmatch(r"[A-Za-z0-9]+", n))


def resolve_mysql_entra_login_name(
    user: str,
    host: str = "",
    *,
    sql_admin_user: str = "",
    sql_admin_password: str = "",
    port: int = 3306,
    auth: str = "",
) -> str:
    """Resolve Entra MySQL login; uses Azure / mysql.user discovery when ``host`` is Azure MySQL."""
    if (host or "").strip() and _is_azure_mysql_host(host):
        try:
            from gui.utils.azure_mysql_entra_discovery import pick_mysql_entra_login_name
        except ImportError:
            from azure_migration_tool.gui.utils.azure_mysql_entra_discovery import (
                pick_mysql_entra_login_name,
            )
        return pick_mysql_entra_login_name(
            user,
            host,
            sql_admin_user=sql_admin_user,
            sql_admin_password=sql_admin_password,
            port=port,
            auth=auth,
        )
    u = (user or "").strip()
    if "@" in u:
        return u
    if u and not _looks_like_windows_sam_name(u):
        return u
    cli_user = ""
    try:
        try:
            from src.utils.azcopy_utils import get_azure_cli_account
        except ImportError:
            from azure_migration_tool.src.utils.azcopy_utils import get_azure_cli_account

        cli_user = (get_azure_cli_account().get("user") or "").strip()
    except Exception:
        cli_user = ""
    if "@" in cli_user:
        return cli_user
    if u:
        raise ValueError(
            f"Microsoft Entra sign-in for MySQL requires your work email (UPN), not '{u}'. "
            "Enter your email in the User/Email field, or run 'az login' first."
        )
    raise ValueError(
        "Microsoft Entra sign-in for MySQL requires your work email (UPN), Entra group "
        "name configured on the server, or run 'az login' first."
    )


def resolve_mysql_entra_upn(user: str, host: str = "", **kwargs) -> str:
    """Backward-compatible alias for :func:`resolve_mysql_entra_login_name`."""
    return resolve_mysql_entra_login_name(user, host, **kwargs)


def materialize_mysql_gui_credentials(
    host: str,
    *,
    user: str,
    password: Optional[str],
    auth: str,
    use_ssl: bool,
    log: Optional[Any] = None,
    port: int = 3306,
    sql_admin_user: str = "",
    sql_admin_password: str = "",
    entra_login: str = "",
) -> tuple[str, str, bool, str]:
    """
    Same Entra resolution as mydumper migration (UPN + token password + SSL).
    Returns (user, password, use_ssl, connector_auth) where connector_auth is ``sql``
    when the password is an Entra access token.
    """
    auth_l = (auth or "sql").strip().lower()
    ssl = bool(use_ssl) or _is_azure_mysql_host(host)
    if auth_l not in MYSQL_ENTRA_AUTHS:
        return ((user or "").strip(), password or "", ssl, auth_l)
    raw_user = (user or "").strip()
    login_name = entra_login.strip() or resolve_mysql_entra_login_name(
        raw_user,
        host,
        sql_admin_user=sql_admin_user,
        sql_admin_password=sql_admin_password,
        port=int(port),
        auth=auth_l,
    )
    try:
        from azure_token_cache import get_mysql_aad_access_token
    except ImportError:
        from azure_migration_tool.azure_token_cache import get_mysql_aad_access_token

    # Token is always for the signed-in person (UPN); MySQL USER may be an Entra group name.
    token_upn = raw_user if "@" in raw_user else ""
    if not token_upn and auth_l != "entra_mfa":
        try:
            try:
                from src.utils.azcopy_utils import get_azure_cli_account
            except ImportError:
                from azure_migration_tool.src.utils.azcopy_utils import get_azure_cli_account

            token_upn = (get_azure_cli_account().get("user") or "").strip()
        except Exception:
            token_upn = ""
    if not token_upn and "@" in login_name:
        token_upn = login_name
    token = get_mysql_aad_access_token(auth_l, token_upn, log=log)
    return login_name, token, True, "sql"


def resolve_mysql_login(
    host: str,
    *,
    user: str,
    password: Optional[str],
    auth: str,
    use_ssl: bool,
) -> tuple[str, str, bool]:
    """Return (user, password, use_ssl) for connectors and mysql CLI defaults."""
    login_user, login_password, need_ssl, _connector_auth = materialize_mysql_gui_credentials(
        host,
        user=user,
        password=password,
        auth=auth,
        use_ssl=use_ssl,
        port=3306,
    )
    return login_user, login_password, need_ssl

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MARIADB_VERSION_DIR = "mariadb-10.11.10-winx64"


def _mariadb_bin_candidates() -> List[Path]:
    """Portable MariaDB client bin folders (dev _tools, installer, PyInstaller app dir)."""
    if sys.platform != "win32":
        return []
    try:
        from src.utils.bcp_tools import get_app_base_dir, get_bundled_resource_dir
    except ImportError:
        try:
            from azure_migration_tool.src.utils.bcp_tools import (
                get_app_base_dir,
                get_bundled_resource_dir,
            )
        except ImportError:
            get_app_base_dir = lambda: _REPO_ROOT  # type: ignore[assignment,misc]
            get_bundled_resource_dir = get_app_base_dir  # type: ignore[assignment]

    rel_tools = Path("tools") / "mariadb_client" / "extracted" / _MARIADB_VERSION_DIR / "bin"
    out: List[Path] = []
    seen: set[str] = set()
    try:
        from src.utils.mydumper_tools import shared_migration_tools_root
    except ImportError:
        try:
            from azure_migration_tool.src.utils.mydumper_tools import shared_migration_tools_root
        except ImportError:
            shared_migration_tools_root = None  # type: ignore[assignment,misc]
    if shared_migration_tools_root is not None:
        p = shared_migration_tools_root() / "mariadb_client" / "extracted" / _MARIADB_VERSION_DIR / "bin"
        if p.is_dir():
            out.append(p)
            seen.add(str(p).lower())
    roots = {_REPO_ROOT, get_app_base_dir(), get_bundled_resource_dir()}
    for root in roots:
        p = Path(root) / rel_tools
        key = str(p).lower()
        if key not in seen:
            seen.add(key)
            if p.is_dir():
                out.append(p)
    installer = _REPO_ROOT / "installer" / "mariadb_client" / "extracted" / _MARIADB_VERSION_DIR / "bin"
    if installer.is_dir():
        out.append(installer)
    return out


def _bundled_lib_dir() -> Optional[Path]:
    candidates = _mariadb_bin_candidates()
    return candidates[0] if candidates else None


def _has_mariadb_connector() -> bool:
    try:
        import mariadb  # noqa: F401

        return True
    except ImportError:
        return False


def _has_pymysql() -> bool:
    try:
        import pymysql  # noqa: F401

        return True
    except ImportError:
        return False


def _ensure_mysql_packages() -> None:
    """Install mariadb + pymysql into the same Python that runs the GUI (once)."""
    if _has_mariadb_connector() or _has_pymysql():
        return
    logger.info(
        "MySQL/MariaDB drivers missing; installing into %s ...", sys.executable
    )
    try:
        from src.utils.subprocess_utils import run_silent
    except ImportError:
        from azure_migration_tool.src.utils.subprocess_utils import run_silent

    run_silent(
        [sys.executable, "-m", "pip", "install", "mariadb", "pymysql", "-q"],
        timeout=300,
        check=True,
    )


def _connect_mariadb(
    *,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    auth: str,
    timeout: int,
    use_ssl: bool = False,
) -> Any:
    import mariadb

    kwargs: Dict[str, Any] = {
        "host": host.strip(),
        "port": int(port),
        "connect_timeout": int(timeout),
    }
    if database:
        kwargs["database"] = database.strip()

    auth_l = (auth or "sql").strip().lower()
    if auth_l == "windows":
        domain = (os.environ.get("USERDOMAIN") or "").strip()
        uname = (user or os.environ.get("USERNAME") or "").strip()
        if domain and "\\" not in uname and "@" not in uname:
            kwargs["user"] = f"{domain}\\{uname}"
        else:
            kwargs["user"] = uname
        kwargs["password"] = ""
    else:
        login_user, login_password, need_ssl = resolve_mysql_login(
            host,
            user=user,
            password=password,
            auth=auth,
            use_ssl=use_ssl,
        )
        kwargs["user"] = login_user
        kwargs["password"] = login_password
        if need_ssl:
            kwargs["ssl"] = True

    lib_dir = _bundled_lib_dir()
    if lib_dir:
        os.environ.setdefault("PATH", "")
        path_prefix = str(lib_dir)
        if path_prefix.lower() not in os.environ["PATH"].lower():
            os.environ["PATH"] = path_prefix + os.pathsep + os.environ["PATH"]

    return mariadb.connect(**kwargs)


def _connect_pymysql(
    *,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    timeout: int,
    use_ssl: bool = False,
    auth: str = "sql",
) -> Any:
    import pymysql

    login_user, login_password, need_ssl = resolve_mysql_login(
        host,
        user=user,
        password=password,
        auth=auth,
        use_ssl=use_ssl,
    )
    connect_kwargs: Dict[str, Any] = dict(
        host=host.strip(),
        port=int(port),
        user=login_user,
        password=login_password,
        database=(database or "").strip() or None,
        connect_timeout=int(timeout),
        charset="utf8mb4",
    )
    if need_ssl:
        connect_kwargs["ssl"] = {"ssl": {}}
    return pymysql.connect(**connect_kwargs)


def connect_to_mysql_mariadb(
    host: str,
    port: int = 3306,
    database: str = "",
    user: str = "",
    password: Optional[str] = None,
    auth: str = "sql",
    timeout: int = 30,
    use_ssl: bool = False,
    logger_obj=None,
    entra_login: str = "",
    on_login: Optional[Callable[[str], None]] = None,
) -> Any:
    """
    Open a MySQL or MariaDB connection.
    auth: sql, windows, entra_mfa, azure_cli, or device_code (Entra for Azure MySQL).
    """
    log = logger_obj or logger
    auth_l = (auth or "sql").strip().lower()
    entra = auth_l in MYSQL_ENTRA_AUTHS
    _log_fn = log.info if hasattr(log, "info") else (log if callable(log) else None)
    identity = (user or "").strip()
    # A directly provisioned user needs no ARM permissions or group name.
    direct = entra and "@" in identity and not entra_login.strip()
    login, password, use_ssl, connector_auth = materialize_mysql_gui_credentials(
        host,
        user=user,
        password=password,
        auth=auth,
        use_ssl=use_ssl,
        log=_log_fn,
        port=port,
        entra_login=identity if direct else entra_login,
    )

    def open_login(name: str):
        return _connect_mysql_drivers(
            host, port, database, name, password, connector_auth, timeout, use_ssl, entra,
        )

    try:
        conn = open_login(login)
    except Exception as exc:
        if not entra or not _login_denied(exc):
            raise
        mapped = login
        if direct and _is_azure_mysql_host(host):
            mapped = resolve_mysql_entra_login_name(identity, host, port=port, auth=auth_l)
        if mapped == login:
            raise _entra_login_error(login, exc) from exc
        login = mapped
        try:
            conn = open_login(login)
        except Exception as mapped_error:
            if not _login_denied(mapped_error):
                raise
            raise _entra_login_error(login, mapped_error) from mapped_error
    if entra and on_login:
        on_login(login)
    return conn


def _entra_login_error(login: str, error: Exception) -> RuntimeError:
    return RuntimeError(
        f"MySQL sign-in failed for '{login}': {error}\n\n"
        "Check that your work account has access to this server. For group access, "
        "check Azure portal → MySQL server → Security → Authentication, or ask your "
        "DBA for the exact MySQL group or alias. Keep your work email for sign-in."
    )


def _login_denied(exc: Exception) -> bool:
    code = getattr(exc, "errno", None) or (exc.args[0] if exc.args else None)
    return code == 1045 or (not isinstance(code, int) and "access denied for user" in str(exc).lower())


def _connect_mysql_drivers(host, port, database, user, password, connector_auth, timeout, use_ssl, entra):
    errors: List[str] = []
    if not _has_mariadb_connector() and not _has_pymysql():
        try:
            _ensure_mysql_packages()
        except Exception as install_err:
            raise RuntimeError(
                "MySQL/MariaDB support requires the 'mariadb' or 'pymysql' package in the "
                f"same Python as this app ({sys.executable}).\n"
                f"Auto-install failed: {install_err}\n"
                "Run: python -m pip install mariadb pymysql"
            ) from install_err

    drivers = ("pymysql", "mariadb") if entra else ("mariadb", "pymysql")

    for driver in drivers:
        if driver == "mariadb":
            if not _has_mariadb_connector():
                errors.append("mariadb package not installed")
                continue
            try:
                conn = _connect_mariadb(
                    host=host,
                    port=port,
                    database=database,
                    user=user,
                    password=password or "",
                    auth=connector_auth,
                    timeout=timeout,
                    use_ssl=use_ssl,
                )
                return conn
            except Exception as e:
                if entra and _login_denied(e):
                    raise
                errors.append(f"mariadb: {e}")
            continue

        if not _has_pymysql():
            errors.append("pymysql package not installed")
            continue
        if connector_auth == "windows":
            raise RuntimeError(
                "Windows (GSSAPI/Kerberos) auth for MySQL/MariaDB requires the 'mariadb' connector. "
                "Install with: pip install mariadb"
            )
        try:
            conn = _connect_pymysql(
                host=host,
                port=port,
                database=database,
                user=user,
                password=password or "",
                timeout=timeout,
                use_ssl=use_ssl,
                auth=connector_auth,
            )
            return conn
        except Exception as e:
            if entra and _login_denied(e):
                raise
            errors.append(f"pymysql: {e}")

    detail = "\n".join(errors)
    raise RuntimeError("Failed to connect to MySQL/MariaDB.\n" + detail)


def list_mysql_databases(
    host: str,
    port: int,
    user: str,
    password: Optional[str],
    auth: str = "sql",
    timeout: int = 15,
    use_ssl: bool = False,
    entra_login: str = "",
    on_login: Optional[Callable[[str], None]] = None,
    log: Optional[Callable[[str], None]] = None,
) -> List[str]:
    """List user databases (excludes system schemas)."""
    conn = connect_to_mysql_mariadb(
        host=host,
        port=port,
        database="",
        user=user,
        password=password,
        auth=auth,
        timeout=timeout,
        use_ssl=use_ssl,
        entra_login=entra_login,
        on_login=on_login,
        logger_obj=log,
    )
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT SCHEMA_NAME
            FROM information_schema.SCHEMATA
            WHERE SCHEMA_NAME NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')
            ORDER BY SCHEMA_NAME
            """
        )
        return [str(row[0]).strip() for row in cur.fetchall() if row and row[0]]
    finally:
        try:
            conn.close()
        except Exception:
            pass


def is_mysql_connection(conn) -> bool:
    mod = type(conn).__module__.lower()
    name = type(conn).__name__.lower()
    if "mariadb" in mod or "pymysql" in mod:
        return True
    if "mysql" in name:
        return True
    try:
        cur = conn.cursor()
        cur.execute("SELECT @@version_comment")
        row = cur.fetchone()
        if row and row[0]:
            text = str(row[0]).lower()
            return "mariadb" in text or "mysql" in text
    except Exception:
        pass
    return False