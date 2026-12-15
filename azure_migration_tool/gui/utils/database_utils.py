# Author: Sa-tish Chauhan

"""
Database utility functions for GUI.
"""

import pyodbc
import logging
import re
import threading
from typing import List, Optional, Union
import sys
from pathlib import Path
import struct
import os

# Add parent directories to path
parent_dir = Path(__file__).parent.parent.parent.parent
sys.path.insert(0, str(parent_dir))


def _get_cached_token_for_mfa(user: str, refresh_if_expiring_soon: bool = True):
    """Get a SILENT cached Azure AD token for MFA so List DBs / Validate reuse the session.

    Silent only (no browser): avoids triggering an MSAL sign-in with the Azure CLI app id that
    Conditional Access can block (AADSTS53003). If nothing is cached, callers fall back to the
    ODBC driver's ActiveDirectoryInteractive (the same sign-in SSMS uses). Returns None if
    unavailable.
    """
    try:
        from azure_migration_tool.azure_token_cache import get_cached_token_silent
        return get_cached_token_silent(user)
    except ImportError:
        pass
    try:
        from azure_token_cache import get_cached_token_silent
        return get_cached_token_silent(user)
    except ImportError:
        pass
    return None


try:
    from src.utils.database import pick_sql_driver, connect_to_database, connect_to_db2_jdbc
except ImportError:
    try:
        from src.utils.database import pick_sql_driver, connect_to_database, connect_to_db2_jdbc
    except ImportError:
        try:
            from utils.database import pick_sql_driver, connect_to_database
            connect_to_db2_jdbc = None
        except ImportError:
            pick_sql_driver = None
            connect_to_database = None
            connect_to_db2_jdbc = None


def _connect_to_db2_jdbc_internal(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    timeout: int = 30,
    logger: Optional[logging.Logger] = None
):
    """
    Connect to DB2 database using JDBC (via jaydebeapi).
    
    This function is used as a fallback when the external DB2 connection module is not available.
    
    Args:
        host: DB2 server hostname
        port: DB2 port (default 50000)
        database: Database name
        user: Username
        password: Password
        timeout: Connection timeout in seconds
        logger: Optional logger
    
    Returns:
        JDBC connection object
    
    Raises:
        ImportError: If jaydebeapi or jpype1 is not installed
        Exception: If connection fails
    """
    try:
        import jaydebeapi
        import jpype
    except ImportError as e:
        raise ImportError(
            "DB2 JDBC support not available. Run: pip install jaydebeapi jpype1"
        ) from e
    
    if logger:
        logger.info(f"Connecting to DB2 at {host}:{port}/{database} via JDBC...")
    
    # Find the DB2 JDBC driver JAR file
    # Get the azure_migration_tool directory (parent of gui/utils)
    azure_tool_dir = Path(__file__).parent.parent.parent
    
    # Common locations to check
    jar_paths = [
        # Environment variable
        os.environ.get("DB2_JDBC_DRIVER_PATH", ""),
        # Relative to azure_migration_tool folder (where user placed it)
        os.path.join(str(azure_tool_dir), "drivers", "db2jcc4.jar"),
        os.path.join(str(azure_tool_dir), "drivers", "db2jcc.jar"),
        # Relative to project root
        os.path.join(str(parent_dir), "drivers", "db2jcc4.jar"),
        os.path.join(str(parent_dir), "drivers", "db2jcc.jar"),
        os.path.join(str(parent_dir), "lib", "db2jcc4.jar"),
        os.path.join(str(parent_dir), "lib", "db2jcc.jar"),
        # Common Windows locations
        r"C:\Program Files\IBM\SQLLIB\java\db2jcc4.jar",
        r"C:\Program Files\IBM\SQLLIB\java\db2jcc.jar",
        r"C:\IBM\SQLLIB\java\db2jcc4.jar",
        r"C:\IBM\SQLLIB\java\db2jcc.jar",
    ]
    
    driver_jar = None
    for path in jar_paths:
        if not path or not os.path.exists(path):
            continue
        if not os.path.isfile(path) or not str(path).lower().endswith(".jar"):
            continue
        driver_jar = path
        break

    if not driver_jar:
        raise FileNotFoundError(
            "DB2 JDBC driver JAR not found or invalid (must be a .jar file). Please either:\n"
            "1. Set the DB2_JDBC_DRIVER_PATH environment variable to the full path of db2jcc4.jar\n"
            "2. Place db2jcc4.jar in the 'drivers' folder under azure_migration_tool (or 'lib' in project root)\n"
            "3. Install IBM Data Server Driver Package\n\n"
            "You can download the driver from:\n"
            "https://www.ibm.com/support/pages/db2-jdbc-driver-versions-and-downloads"
        )

    driver_jar = os.path.abspath(driver_jar)
    if logger:
        logger.info(f"Using DB2 JDBC driver: {driver_jar}")

    # Classpath safe for JVM on Windows: absolute path, forward slashes, quoted if path has spaces
    path_for_cp = driver_jar.replace("\\", "/")
    if " " in path_for_cp:
        classpath_arg = f'-Djava.class.path="{path_for_cp}"'
    else:
        classpath_arg = f"-Djava.class.path={path_for_cp}"

    # Start JVM if not already started
    if not jpype.isJVMStarted():
        jpype.startJVM(jpype.getDefaultJVMPath(), classpath_arg)

    # If JVM was already started, verify DB2 driver is on classpath; if not, raise clear error
    if jpype.isJVMStarted():
        try:
            jpype.JClass("com.ibm.db2.jcc.DB2Driver")
        except (TypeError, Exception):
            raise RuntimeError(
                "The JVM was already started without the DB2 driver. The DB2 JDBC driver (db2jcc4.jar) "
                "must be on the classpath when the JVM starts.\n\n"
                "Please restart the application and run Legacy Data (or Schema) validation again so that "
                "this tool can start the JVM with the DB2 JAR. Ensure no other program or plugin starts "
                "Java before you use DB2 comparison.\n\n"
                "You can also set DB2_JDBC_DRIVER_PATH to the full path of db2jcc4.jar before starting the app."
            ) from None

    # JDBC connection URL
    jdbc_url = f"jdbc:db2://{host}:{port}/{database}"
    jdbc_driver = "com.ibm.db2.jcc.DB2Driver"

    try:
        conn = jaydebeapi.connect(
            jdbc_driver,
            jdbc_url,
            [user, password],
            driver_jar,
        )
        
        if logger:
            logger.info(f"Successfully connected to DB2 database: {database}")
        
        return conn
        
    except Exception as e:
        if logger:
            logger.error(f"Failed to connect to DB2: {e}")
        raise

logger = logging.getLogger(__name__)


def connect_to_any_database(
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    db_type: str = "sqlserver",
    port: int = 50000,
    driver: Optional[str] = None,
    timeout: int = 30
) -> Union[pyodbc.Connection, object]:
    """
    Connect to any database type (SQL Server or DB2).
    
    This is the unified connection function that should be used throughout the GUI.
    
    Args:
        server: Server name/hostname
        database: Database name
        auth: Authentication type (for SQL Server: entra_mfa, entra_password, sql, windows)
        user: Username
        password: Password
        db_type: Database type - "sqlserver", "db2", "mysql", or "mariadb"
        port: Port number (used for DB2, default 50000)
        driver: ODBC driver name (auto-detected if not provided)
        timeout: Connection timeout in seconds
    
    Returns:
        Connection object (pyodbc.Connection for SQL Server, jaydebeapi connection for DB2)
    
    Raises:
        Exception: If connection fails
    """
    db_type_l = (db_type or "sqlserver").strip().lower()
    if db_type_l in ("mysql", "mariadb"):
        try:
            from gui.utils.mysql_connection import connect_to_mysql_mariadb, MYSQL_ENTRA_AUTHS
        except ImportError:
            from azure_migration_tool.gui.utils.mysql_connection import (
                connect_to_mysql_mariadb,
                MYSQL_ENTRA_AUTHS,
            )

        auth_l = (auth or "sql").strip().lower()
        host_l = (server or "").strip().lower()
        use_ssl = auth_l in MYSQL_ENTRA_AUTHS or "mysql.database.azure.com" in host_l
        return connect_to_mysql_mariadb(
            host=server,
            port=int(port) if port else 3306,
            database=database,
            user=user,
            password=password,
            auth=auth,
            timeout=timeout,
            use_ssl=use_ssl,
            logger_obj=logger,
        )

    if db_type_l == "db2":
        # Use DB2 JDBC connection
        if connect_to_db2_jdbc is not None:
            # Use external implementation if available
            return connect_to_db2_jdbc(
                host=server,
                port=port,
                database=database,
                user=user,
                password=password,
                timeout=timeout,
                logger=logger
            )
        else:
            # Use internal implementation
            return _connect_to_db2_jdbc_internal(
                host=server,
                port=port,
                database=database,
                user=user,
                password=password,
                timeout=timeout,
                logger=logger
            )
    else:
        # SQL Server connection
        return connect_with_msal_cache(
            server=server,
            database=database,
            auth=auth,
            user=user,
            password=password,
            driver=driver,
            timeout=timeout
        )


def connect_with_msal_cache(
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    driver: Optional[str] = None,
    timeout: int = 30
) -> pyodbc.Connection:
    """
    Connect to SQL Server with MSAL token cache support.
    
    For entra_mfa authentication:
    1. Tries to get cached MSAL token first (no MFA prompt if cached)
    2. If token available: Uses SQL_COPT_SS_ACCESS_TOKEN connection attribute
    3. If no token: Falls back to ActiveDirectoryInteractive (will prompt once, then cache)
    
    Args:
        server: Server name/address
        database: Database name
        auth: Authentication type (entra_mfa, entra_password, sql, windows)
        user: Username (required for entra_mfa, entra_password, sql)
        password: Password (required for entra_password, sql)
        driver: ODBC driver name (auto-detected if not provided)
        timeout: Connection timeout in seconds
    
    Returns:
        pyodbc.Connection object
    
    Raises:
        Exception: If connection fails
    """
    try:
        from src.utils.sql_server_name import validate_sql_server_name
    except ImportError:
        from azure_migration_tool.src.utils.sql_server_name import validate_sql_server_name

    server = validate_sql_server_name(server)
    auth = (auth or "").strip().lower()
    
    # Pick driver if not provided
    if not driver:
        if pick_sql_driver:
            temp_logger = logging.getLogger(__name__)
            temp_logger.setLevel(logging.WARNING)
            driver = pick_sql_driver(temp_logger)
        else:
            drivers = pyodbc.drivers()
            preferred = [
                "ODBC Driver 18 for SQL Server",
                "ODBC Driver 17 for SQL Server",
                "ODBC Driver 13 for SQL Server",
            ]
            driver = None
            for name in preferred:
                if name in drivers:
                    driver = name
                    break
            if not driver:
                for d in drivers:
                    if "SQL Server" in d:
                        driver = d
                        break
            if not driver:
                raise RuntimeError("No SQL Server ODBC driver found")
    
    # Prefer connect_to_database — full silent cache, broker, and Azure CLI fallbacks (do not swallow errors).
    if connect_to_database:
        temp_logger = logging.getLogger(__name__)
        temp_logger.setLevel(logging.WARNING)
        return connect_to_database(
            server=server,
            db=database,
            user=user,
            driver=driver,
            auth=auth,
            password=password,
            timeout=timeout,
            logger=temp_logger,
        )

    # Fallback only when connect_to_database is unavailable
    # TrustServerCertificate=yes for Windows auth (on-prem SQL Server often has untrusted certs)
    driver_str = "{" + driver + "}"
    trust_cert = "yes" if (auth or "").strip().lower() == "windows" else "no"
    base = f"Driver={driver_str};Server={server};Database={database};Encrypt=yes;TrustServerCertificate={trust_cert};"
    
    if auth == "entra_mfa":
        if not user:
            raise ValueError("For entra_mfa auth, user (UPN/email) is required.")
        # Use cached token when available so List DBs + Validate use same session (no second prompt)
        try:
            access_token = _get_cached_token_for_mfa(user, refresh_if_expiring_soon=True)
            if access_token:
                token_bytes = access_token.encode('utf-16-le')
                token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
                return pyodbc.connect(base, timeout=timeout, attrs_before={1256: token_struct})
        except Exception:
            pass
        conn_str = base + f"UID={user};Authentication=ActiveDirectoryInteractive;"
        return pyodbc.connect(conn_str, timeout=timeout)
    
    elif auth == "entra_password":
        if not user or not password:
            raise ValueError("For entra_password auth, user and password are required.")
        conn_str = base + f"UID={user};PWD={password};Authentication=ActiveDirectoryPassword;"
        return pyodbc.connect(conn_str, timeout=timeout)
    
    elif auth == "sql":
        if not user or not password:
            raise ValueError("For sql auth, user and password are required.")
        conn_str = base + f"UID={user};PWD={password};"
        return pyodbc.connect(conn_str, timeout=timeout)
    
    elif auth == "windows":
        conn_str = base + "Trusted_Connection=yes;"
        return pyodbc.connect(conn_str, timeout=timeout)

    elif auth in ("azure_cli", "device_code"):
        access_token = None
        if auth == "azure_cli":
            try:
                from azure_migration_tool.azure_token_cache import (
                    get_token_via_azure_cli,
                    get_sql_token_via_broker,
                )
            except ImportError:
                from azure_token_cache import get_token_via_azure_cli, get_sql_token_via_broker
            access_token = get_token_via_azure_cli()
            if not access_token:
                access_token = get_sql_token_via_broker(username=user or None)
            if not access_token:
                raise RuntimeError(
                    "Could not sign in via Azure CLI or the Windows broker. Run 'az login', or use "
                    "'Microsoft account (with MFA)' or 'SQL Server login'."
                )
        else:
            try:
                from azure_migration_tool.azure_token_cache import get_token_device_code
            except ImportError:
                from azure_token_cache import get_token_device_code
            access_token = get_token_device_code(user or "")
            if not access_token:
                raise RuntimeError("Device code sign-in did not complete.")
        token_bytes = access_token.encode("utf-16-le")
        token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
        return pyodbc.connect(base, timeout=timeout, attrs_before={1256: token_struct})

    else:
        raise ValueError(f"Unknown auth type: {auth}")


_TOKEN_AUTHS_NEED_UI = frozenset({"entra_mfa", "azure_cli", "device_code", "entra_password"})


def _list_databases_impl(
    server: str,
    auth: str,
    user: str,
    password: Optional[str],
    timeout: int,
) -> List[str]:
    """Core list-databases logic (must run on Tk main thread for Entra interactive auth)."""
    try:
        from src.utils.sql_server_name import validate_sql_server_name
    except ImportError:
        from azure_migration_tool.src.utils.sql_server_name import validate_sql_server_name

    server = validate_sql_server_name(server)
    auth = (auth or "").strip().lower()

    try:
        if connect_to_database:
            temp_logger = logging.getLogger(__name__)
            temp_logger.setLevel(logging.WARNING)
            if pick_sql_driver:
                driver = pick_sql_driver(temp_logger)
            else:
                drivers = pyodbc.drivers()
                preferred = [
                    "ODBC Driver 18 for SQL Server",
                    "ODBC Driver 17 for SQL Server",
                    "ODBC Driver 13 for SQL Server",
                ]
                driver = None
                for name in preferred:
                    if name in drivers:
                        driver = name
                        break
                if not driver:
                    for d in drivers:
                        if "SQL Server" in d:
                            driver = d
                            break
                if not driver:
                    raise RuntimeError("No SQL Server ODBC driver found")
            conn = connect_to_database(
                server=server,
                db="master",
                user=user,
                driver=driver,
                auth=auth,
                password=password,
                timeout=timeout,
                logger=temp_logger,
            )
        else:
            conn = connect_with_msal_cache(
                server=server,
                database="master",
                auth=auth,
                user=user,
                password=password,
                timeout=timeout,
            )
        try:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT name
                FROM sys.databases
                WHERE name NOT IN ('master', 'tempdb', 'model', 'msdb')
                ORDER BY name
            """
            )
            return [row[0] for row in cursor.fetchall()]
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"Error listing databases from {server}: {e}")
        raise


def list_databases(
    server: str,
    auth: str,
    user: str,
    password: Optional[str],
    timeout: int = 10,
    tk_root=None,
) -> List[str]:
    """List all databases on a SQL Server (uses shared connect_to_database token cache)."""
    auth_l = (auth or "").strip().lower()
    needs_ui = auth_l in _TOKEN_AUTHS_NEED_UI

    def _run() -> List[str]:
        return _list_databases_impl(server, auth_l, user, password, timeout)

    if tk_root is not None and needs_ui:
        try:
            from gui.utils.tk_main_thread import run_on_main_thread
        except ImportError:
            from azure_migration_tool.gui.utils.tk_main_thread import run_on_main_thread
        return run_on_main_thread(tk_root, _run, timeout=float(timeout) + 180.0)

    if needs_ui and threading.current_thread() is not threading.main_thread():
        logger.warning(
            "list_databases(%s): Entra auth from a background thread can break token cache; "
            "pass tk_root=your Toplevel/Frame.",
            auth_l,
        )
    return _run()


def _dedupe_preserve_order(names: List[str]) -> List[str]:
    seen: set[str] = set()
    out: List[str] = []
    for name in names:
        text = (name or "").strip()
        if not text:
            continue
        key = text.casefold()
        if key in seen:
            continue
        seen.add(key)
        out.append(text)
    return out


def _parse_db2_list_db_directory_rows(rows, description) -> List[str]:
    """Parse SYSPROC.ADMIN_CMD('LIST DB DIRECTORY') output from JDBC."""
    aliases: List[str] = []
    columns = [str(col[0] if isinstance(col, (tuple, list)) else col) for col in (description or [])]
    for row in rows or []:
        cells = [str(c or "").strip() for c in row]
        for cell in cells:
            if not cell:
                continue
            match = re.search(r"database alias\s*[=:]\s*([^\s,;]+)", cell, flags=re.I)
            if match:
                aliases.append(match.group(1))
        for idx, col_name in enumerate(columns):
            if "alias" not in col_name.lower():
                continue
            if idx >= len(cells):
                continue
            val = cells[idx]
            if val and "database alias" not in val.lower():
                aliases.append(val)
    return _dedupe_preserve_order(aliases)


def _db2_jdbc_catalog_names(conn) -> List[str]:
    names: List[str] = []
    try:
        jconn = getattr(conn, "jconn", None)
        if jconn is None:
            return names
        rs = jconn.getMetaData().getCatalogs()
        while rs.next():
            text = str(rs.getString(1) or "").strip()
            if text:
                names.append(text)
        try:
            rs.close()
        except Exception:
            pass
    except Exception:
        pass
    return _dedupe_preserve_order(names)


def _list_db2_databases_via_catalog(
    host: str,
    port: int,
    user: str,
    password: str,
    catalog: str,
    *,
    timeout: int = 60,
) -> List[str]:
    if connect_to_db2_jdbc:
        conn = connect_to_db2_jdbc(host, port, catalog, user, password, timeout=timeout)
    else:
        conn = _connect_to_db2_jdbc_internal(
            host, port, catalog, user, password, timeout=timeout, logger=logger
        )
    try:
        cur = conn.cursor()
        names: List[str] = []
        try:
            cur.execute("CALL SYSPROC.ADMIN_CMD(?)", ["LIST DB DIRECTORY"])
            while True:
                if cur.description:
                    rows = cur.fetchall()
                    names.extend(_parse_db2_list_db_directory_rows(rows, cur.description))
                try:
                    more = cur.nextset()
                except Exception:
                    break
                if not more:
                    break
        except Exception as exc:
            logger.debug("DB2 ADMIN_CMD LIST DB DIRECTORY failed (%s); trying JDBC catalogs.", exc)
        if not names:
            names = _db2_jdbc_catalog_names(conn)
        if not names:
            names = [catalog]
        return _dedupe_preserve_order(names)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _db2_can_connect(
    host: str,
    port: int,
    user: str,
    password: str,
    database: str,
    *,
    timeout: int = 12,
) -> bool:
    try:
        if connect_to_db2_jdbc:
            conn = connect_to_db2_jdbc(
                host, port, database, user, password, timeout=timeout
            )
        else:
            conn = _connect_to_db2_jdbc_internal(
                host,
                port,
                database,
                user,
                password,
                timeout=timeout,
                logger=logger,
            )
        try:
            conn.close()
        except Exception:
            pass
        return True
    except Exception:
        return False


def _db2_known_databases_for_host(host: str) -> List[str]:
    try:
        from gui.utils.server_config import load_saved_servers
    except ImportError:
        from azure_migration_tool.gui.utils.server_config import load_saved_servers

    target = (host or "").strip().casefold()
    if not target:
        return []
    names: List[str] = []
    for row in load_saved_servers():
        if (row.get("db_type") or "").strip().lower() != "db2":
            continue
        if (row.get("server") or "").strip().casefold() != target:
            continue
        db = (row.get("database") or "").strip()
        if db:
            names.append(db)
    return _dedupe_preserve_order(names)


def list_db2_databases(
    host: str,
    user: str,
    password: str,
    catalog_database: Optional[str] = None,
    *,
    port: int = 50000,
    timeout: int = 60,
    filter_connectable: bool = False,
    ssh_user: Optional[str] = None,
    ssh_password: Optional[str] = None,
    ssh_port: int = 22,
    ssh_key_path: Optional[str] = None,
    try_ssh_first: bool = True,
) -> List[str]:
    """List DB2 databases using one known catalog connection (not the login name)."""
    if not host or not user or not password:
        raise ValueError("Host, user, and password are required.")

    catalog = (catalog_database or "").strip()

    try:
        port = int(port)
    except (TypeError, ValueError):
        port = 50000

    names: List[str] = []
    if try_ssh_first:
        try:
            from gui.utils.db2_ssh_discovery import list_db2_databases_via_ssh
        except ImportError:
            from azure_migration_tool.gui.utils.db2_ssh_discovery import (
                list_db2_databases_via_ssh,
            )
        su = (ssh_user or user or "").strip()
        sp = ssh_password if ssh_password is not None else password
        if su and sp:
            try:
                names = list_db2_databases_via_ssh(
                    host,
                    su,
                    sp,
                    ssh_port=ssh_port,
                    ssh_key_path=ssh_key_path,
                    timeout=max(timeout, 60),
                )
                logger.info("SSH listed %d DB2 database(s) on %s", len(names), host)
            except Exception as exc:
                logger.info("SSH DB2 list skipped (%s), falling back to JDBC.", exc)

    if names:
        names = _dedupe_preserve_order(names + _db2_known_databases_for_host(host))
        if not filter_connectable or len(names) <= 1:
            return names
        probe_timeout = min(12, max(5, int(timeout / 4)))
        reachable = [
            db
            for db in names
            if _db2_can_connect(host, port, user, password, db, timeout=probe_timeout)
        ]
        if reachable:
            return _dedupe_preserve_order(reachable)
        return names

    if not catalog:
        raise ValueError(
            "Enter one DB2 database you can connect to, or enable SSH access on port 22 "
            "so the tool can run db2 list db directory."
        )

    try:
        names = _list_db2_databases_via_catalog(
            host, port, user, password, catalog, timeout=timeout
        )
    except Exception as exc:
        err_text = str(exc)
        hint = ""
        if "28000" in err_text or "authorization" in err_text.lower():
            hint = (
                " If this login cannot use JDBC, use SSH (PuTTY/Pageant or ssh_user) "
                "and set catalog database to one you can reach (e.g. D_AUPY)."
            )
        raise RuntimeError(
            f"Could not connect to DB2 catalog database '{catalog}' on {host}: {exc}.{hint}"
        ) from exc

    names = _dedupe_preserve_order(names + _db2_known_databases_for_host(host))

    if not filter_connectable or len(names) <= 1:
        return names

    probe_timeout = min(12, max(5, int(timeout / 4)))
    reachable = [
        db
        for db in names
        if _db2_can_connect(
            host, port, user, password, db, timeout=probe_timeout
        )
    ]
    if reachable:
        return _dedupe_preserve_order(reachable)
    if _db2_can_connect(host, port, user, password, catalog, timeout=probe_timeout):
        return [catalog]
    return names


def list_sql_schemas(
    server: str,
    database: str,
    auth: str,
    user: str,
    password: Optional[str],
    *,
    timeout: int = 30,
    tk_root=None,
) -> List[str]:
    """List schemas in a SQL Server / Azure SQL database."""

    def _run() -> List[str]:
        if connect_to_database:
            temp_logger = logging.getLogger(__name__)
            temp_logger.setLevel(logging.WARNING)
            driver = pick_sql_driver(temp_logger) if pick_sql_driver else None
            if not driver:
                raise RuntimeError("No SQL Server ODBC driver found")
            conn = connect_to_database(
                server=server,
                db=database,
                user=user,
                driver=driver,
                auth=(auth or "windows").strip().lower(),
                password=password,
                timeout=timeout,
                logger=temp_logger,
            )
        else:
            conn = connect_with_msal_cache(
                server=server,
                database=database,
                auth=auth,
                user=user,
                password=password,
                timeout=timeout,
            )
        try:
            cur = conn.cursor()
            cur.execute("SELECT name FROM sys.schemas ORDER BY name")
            return [str(row[0]).strip() for row in cur.fetchall() if row and row[0]]
        finally:
            conn.close()

    auth_l = (auth or "").strip().lower()
    if tk_root is not None and auth_l in _TOKEN_AUTHS_NEED_UI:
        try:
            from gui.utils.tk_main_thread import run_on_main_thread
        except ImportError:
            from azure_migration_tool.gui.utils.tk_main_thread import run_on_main_thread
        return run_on_main_thread(tk_root, _run, timeout=float(timeout) + 180.0)
    return _run()
