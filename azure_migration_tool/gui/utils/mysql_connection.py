# Author: S@tish Ch@uhan

"""
MySQL / MariaDB connections for the GUI (MariaDB Connector/Python, pymysql fallback).
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_BUNDLED_MARIADB_BIN = (
    _REPO_ROOT
    / "_tools"
    / "mariadb_client"
    / "extracted"
    / "mariadb-10.11.10-winx64"
    / "bin"
)


def _bundled_lib_dir() -> Optional[Path]:
    if sys.platform != "win32":
        return None
    if _BUNDLED_MARIADB_BIN.is_dir():
        return _BUNDLED_MARIADB_BIN
    return None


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
    subprocess.check_call(
        [sys.executable, "-m", "pip", "install", "mariadb", "pymysql", "-q"],
        timeout=300,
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
        kwargs["user"] = (user or "").strip()
        kwargs["password"] = password or ""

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
) -> Any:
    import pymysql

    return pymysql.connect(
        host=host.strip(),
        port=int(port),
        user=(user or "").strip(),
        password=password or "",
        database=(database or "").strip() or None,
        connect_timeout=int(timeout),
        charset="utf8mb4",
    )


def connect_to_mysql_mariadb(
    host: str,
    port: int = 3306,
    database: str = "",
    user: str = "",
    password: Optional[str] = None,
    auth: str = "sql",
    timeout: int = 30,
    logger_obj=None,
) -> Any:
    """
    Open a MySQL or MariaDB connection.
    auth: 'sql' (default) or 'windows' (Kerberos/GSSAPI when server and client support it).
    """
    log = logger_obj or logger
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

    if _has_mariadb_connector():
        try:
            conn = _connect_mariadb(
                host=host,
                port=port,
                database=database,
                user=user,
                password=password or "",
                auth=auth,
                timeout=timeout,
            )
            if log:
                log.info("Connected to MySQL/MariaDB via mariadb connector (%s:%s)", host, port)
            return conn
        except Exception as e:
            errors.append(f"mariadb: {e}")

    try:
        import pymysql  # noqa: F401
    except ImportError as e:
        raise RuntimeError(
            "MySQL/MariaDB support requires the 'mariadb' or 'pymysql' package. "
            f"Install into {sys.executable}: python -m pip install mariadb pymysql\n"
            f"Details: {errors or [e]}"
        ) from e

    if (auth or "sql").strip().lower() == "windows":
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
        )
        if log:
            log.info("Connected to MySQL/MariaDB via pymysql (%s:%s)", host, port)
        return conn
    except Exception as e:
        errors.append(f"pymysql: {e}")
        raise RuntimeError(
            "Failed to connect to MySQL/MariaDB.\n" + "\n".join(errors)
        ) from e


def list_mysql_databases(
    host: str,
    port: int,
    user: str,
    password: Optional[str],
    auth: str = "sql",
    timeout: int = 15,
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