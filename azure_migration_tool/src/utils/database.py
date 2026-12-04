# Author: S@tish Ch@uhan

"""Database connection utilities."""

import os
import sys
import logging
import struct
from pathlib import Path
from typing import Optional, Tuple, Dict, Any, List

import pyodbc


def register_pyodbc_backup_converters(conn: pyodbc.Connection) -> None:
    """
    Register pyodbc output converters for rare ODBC SQL type codes some drivers return
    for SQL Server metadata (e.g. HY106 / 'type -16 / -25 is not yet supported' on fetch).

    **Only call this on connections used for schema backup.** Converters apply only when
    the driver actually returns those type codes; they do not change behavior for
    columns the driver already maps to standard Python types (backward compatible).

    See: https://github.com/mkleehammer/pyodbc/wiki/Using-an-Output-Converter-function
    """
    if conn is None or not hasattr(conn, "add_output_converter"):
        return

    def _coerce_unknown_sql_type(val):
        if val is None:
            return None
        if isinstance(val, str):
            return val
        if isinstance(val, (bytes, bytearray)):
            b = bytes(val)
            if len(b) == 0:
                return ""
            # Wide-character payloads (common for SQL Server string-like types)
            try:
                s = b.decode("utf-16-le").split("\x00", 1)[0]
                if s:
                    return s
            except Exception:
                pass
            try:
                return b.decode("utf-8", errors="replace")
            except Exception:
                pass
            # Single-byte bit / tinyint-style payloads
            if len(b) == 1:
                return int(b[0])
            # 4-byte little-endian int
            if len(b) == 4:
                try:
                    return struct.unpack("<i", b)[0]
                except Exception:
                    pass
            # ODBC TIMESTAMP_STRUCT-style (16 bytes) — best-effort string for logging/DDL only
            if len(b) >= 8:
                try:
                    y, mo, d, h, mi, s, f100ns = struct.unpack("<6H I", b[:16])
                    if 1 <= mo <= 12 and 1 <= d <= 31 and y >= 1900:
                        return f"{y:04d}-{mo:02d}-{d:02d} {h:02d}:{mi:02d}:{s:02d}"
                except Exception:
                    pass
        return val

    # Negative codes: driver-specific types not mapped by some pyodbc builds (Azure MI + ODBC 18 common).
    for code in (-16, -25):
        try:
            conn.add_output_converter(code, _coerce_unknown_sql_type)
        except Exception:
            pass


def resolve_password(cli_value: Optional[str], default_value: Optional[str], env_key: str) -> Optional[str]:
    """Resolve password from CLI, default, or environment variable (in that order)"""
    if cli_value:
        return cli_value
    if default_value:
        return default_value
    return os.environ.get(env_key)


def get_driver_install_instructions() -> str:
    """Get instructions for installing ODBC driver."""
    is_64bit = sys.maxsize > 2**32
    arch = "64-bit" if is_64bit else "32-bit"
    
    return f"""
=== ODBC Driver Installation Required ===

Your Python is {arch}. Install the matching ODBC driver:

Option 1 - Download from Microsoft:
  https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server
  Download "ODBC Driver 18 for SQL Server" ({arch})

Option 2 - Using winget (Windows 10/11):
  winget install Microsoft.msodbcsql18

Option 3 - Using the GUI:
  Run the Azure Migration Tool GUI and go to:
  Tools > Install ODBC Driver

After installation, restart your application.
"""


def check_odbc_driver() -> Tuple[bool, Optional[str]]:
    """
    Check if a SQL Server ODBC driver is available.
    
    Returns:
        Tuple of (is_available, driver_name or None)
    """
    try:
        drivers = pyodbc.drivers()
    except Exception:
        return False, None
    
    preferred = [
        "ODBC Driver 18 for SQL Server",
        "ODBC Driver 17 for SQL Server",
        "ODBC Driver 13 for SQL Server",
        "SQL Server",
    ]
    
    for name in preferred:
        if name in drivers:
            return True, name
    
    for d in drivers:
        if "SQL Server" in d:
            return True, d
    
    return False, None


def check_db2_driver() -> Tuple[bool, Optional[str]]:
    """
    Check if a DB2 ODBC driver is available.
    
    Returns:
        Tuple of (is_available, driver_name or None)
    """
    try:
        drivers = pyodbc.drivers()
    except Exception:
        return False, None
    
    # Common DB2 driver names
    preferred = [
        "IBM DB2 ODBC DRIVER",
        "IBM DB2 ODBC DRIVER - DB2COPY1",
        "IBM DB2 ODBC DRIVER - DB2COPY2",
        "DB2",
    ]
    
    for name in preferred:
        if name in drivers:
            return True, name
    
    # Check for any driver containing "DB2"
    for d in drivers:
        if "DB2" in d.upper():
            return True, d
    
    return False, None


def pick_sql_driver(logger) -> str:
    """
    Select best available SQL Server ODBC driver.
    Returns driver name or raises RuntimeError if none found.
    """
    drivers = pyodbc.drivers()
    logger.info(
        "ODBC drivers visible to pyodbc (%d): %s",
        len(drivers),
        ", ".join(drivers) if drivers else "NONE",
    )
    preferred = [
        "ODBC Driver 18 for SQL Server",
        "ODBC Driver 17 for SQL Server",
        "ODBC Driver 13 for SQL Server",
        "SQL Server",
    ]
    for name in preferred:
        if name in drivers:
            logger.info("Selected ODBC driver: %s", name)
            return name
    for d in reversed(drivers):
        if "SQL Server" in d:
            logger.info("Selected ODBC driver (fallback): %s", d)
            return d
    
    # No driver found - provide helpful error message
    error_msg = "No SQL Server ODBC driver found.\n" + get_driver_install_instructions()
    logger.error(error_msg)
    raise RuntimeError(error_msg)


def build_conn_str(
    server: str,
    db: str,
    user: str,
    driver: str,
    auth: str,
    password: Optional[str],
) -> str:
    """
    Build ODBC connection string for SQL Server.
    
    Args:
        server: Server name/address
        db: Database name
        user: Username
        driver: ODBC driver name
        auth: Authentication type (entra_mfa | entra_password | sql | windows)
        password: Password (required for entra_password and sql auth)
    
    Returns:
        Connection string
    
    Raises:
        ValueError: If auth type is invalid or required params missing
    """
    auth = (auth or "").strip().lower()
    # Use TrustServerCertificate=yes for Windows auth (on-prem SQL Server often has untrusted certs; matches SSMS behavior)
    trust_cert = "yes" if auth == "windows" else "no"
    base = f"Driver={{{driver}}};Server={server};Database={db};Encrypt=yes;TrustServerCertificate={trust_cert};"

    if auth == "entra_mfa":
        if not user:
            raise ValueError("For entra_mfa auth, user (UPN/email) is required.")
        
        # Try to get cached MSAL token first (persists across app restarts)
        # This provides better persistence than relying solely on ODBC's Windows Credential Manager
        try:
            # Try importing from root level (azure_token_cache.py)
            # Add root directory to path if not already there
            import sys
            from pathlib import Path
            root_dir = Path(__file__).parent.parent.parent
            root_str = str(root_dir)
            if root_str not in sys.path:
                sys.path.insert(0, root_str)
            
            from azure_token_cache import get_cached_token
            
            access_token = get_cached_token(user, refresh_if_expiring_soon=True)
            if access_token:
                # NOTE: ODBC Driver 18 doesn't support AccessToken= in connection strings
                # This function should not be used directly for entra_mfa - use connect_to_database() instead
                # For backward compatibility, we still return it but it may not work
                # The caller should use connect_to_database() which uses SQL_COPT_SS_ACCESS_TOKEN
                logger = logging.getLogger(__name__)
                logger.warning(
                    "build_conn_str() with entra_mfa returns AccessToken= which doesn't work with ODBC Driver 18. "
                    "Use connect_to_database() instead which uses SQL_COPT_SS_ACCESS_TOKEN."
                )
                # Still return it for backward compatibility, but it will likely fail
                return base + f"UID={user};AccessToken={access_token};"
        except ImportError:
            # MSAL library not available, fall back to interactive authentication
            # ODBC driver will cache in Windows Credential Manager (less reliable across restarts)
            pass
        except Exception as e:
            # Token fetch failed (e.g., cache file corrupted, network issue)
            # Log at debug level and fall back to interactive authentication
            logger = logging.getLogger(__name__)
            logger.debug(f"Could not get cached MSAL token for {user}: {e}, falling back to interactive auth")
        
        # Fallback to interactive authentication (ODBC will cache in Windows Credential Manager)
        # Note: This cache may not persist reliably across app restarts
        return base + f"UID={user};Authentication=ActiveDirectoryInteractive;"

    if auth == "entra_password":
        if not user or not password:
            raise ValueError("For entra_password auth, user and password are required.")
        return base + f"UID={user};PWD={password};Authentication=ActiveDirectoryPassword;"

    if auth == "sql":
        if not user or not password:
            raise ValueError("For sql auth, user and password are required (or set env variable).")
        return base + f"UID={user};PWD={password};"

    if auth == "windows":
        return base + "Trusted_Connection=yes;"

    raise ValueError(f"Unknown auth type '{auth}'. Use: entra_mfa | entra_password | sql | windows")


def connect_to_database(
    server: str,
    db: str,
    user: str,
    driver: str,
    auth: str,
    password: Optional[str],
    timeout: int = 30,
    logger: Optional[logging.Logger] = None,
) -> pyodbc.Connection:
    """
    Connect to SQL Server database with automatic token handling.
    
    For entra_mfa authentication, this function:
    1. Tries a SILENT cached MSAL token (no browser prompt)
    2. If token available: Uses SQL_COPT_SS_ACCESS_TOKEN connection attribute
    3. If no token: Falls back to the ODBC driver's ActiveDirectoryInteractive (the same
       sign-in mechanism SSMS uses). We deliberately do NOT trigger an MSAL interactive
       browser with the Azure CLI app id, because org Conditional Access can block it
       (AADSTS53003) while still allowing the SQL driver sign-in that SSMS uses.
    
    Args:
        server: Server name/address
        db: Database name
        user: Username
        driver: ODBC driver name
        auth: Authentication type (entra_mfa | entra_password | sql | windows)
        password: Password (required for entra_password and sql auth)
        timeout: Connection timeout in seconds
        logger: Optional logger for debug messages
    
    Returns:
        pyodbc.Connection object
    """
    try:
        from src.utils.sql_server_name import validate_sql_server_name
    except ImportError:
        from azure_migration_tool.src.utils.sql_server_name import validate_sql_server_name

    try:
        server = validate_sql_server_name(server)
    except ValueError as exc:
        raise ValueError(str(exc)) from exc

    auth = (auth or "").strip().lower()
    
    # Use TrustServerCertificate=yes for Windows auth (on-prem SQL Server often has untrusted certs; matches SSMS behavior)
    trust_cert = "yes" if auth == "windows" else "no"
    base = f"Driver={{{driver}}};Server={server};Database={db};Encrypt=yes;TrustServerCertificate={trust_cert};"
    
    if auth == "entra_mfa":
        if not user:
            raise ValueError("For entra_mfa auth, user (UPN/email) is required.")
        
        # Try to get cached MSAL token first (persists across app restarts)
        try:
            # Try importing from root level (azure_token_cache.py)
            import sys
            from pathlib import Path
            root_dir = Path(__file__).parent.parent.parent
            root_str = str(root_dir)
            if root_str not in sys.path:
                sys.path.insert(0, root_str)
            
            from azure_token_cache import get_cached_token_silent

            # Silent only — never opens the Azure CLI browser (which Conditional Access may block).
            # If there is no usable cached token, we fall through to ODBC ActiveDirectoryInteractive.
            access_token = get_cached_token_silent(user)
            if access_token:
                # ODBC Driver 18 doesn't support AccessToken= in connection string
                # Use SQL_COPT_SS_ACCESS_TOKEN connection attribute instead (1256)
                if logger:
                    logger.debug("Using cached MSAL token via SQL_COPT_SS_ACCESS_TOKEN")
                
                # Build connection string WITHOUT UID, PWD, or Authentication when using token attribute
                # CRITICAL: ODBC Driver 18 requires connection string to have NO auth parameters when using SQL_COPT_SS_ACCESS_TOKEN
                conn_str = base
                
                if logger:
                    logger.debug(f"Connection string for token auth (no UID/PWD/Auth): {conn_str}")
                
                # SQL_COPT_SS_ACCESS_TOKEN = 1256
                # Token must be encoded as UTF-16-LE bytes and packed in struct: <I (4-byte length) + bytes
                token_bytes = access_token.encode('utf-16-le')
                token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
                
                if logger:
                    logger.debug(f"Token encoded: {len(token_bytes)} UTF-16-LE bytes, struct: {len(token_struct)} bytes")
                
                # Connect using attrs_before to pass token
                # This is the ONLY supported way to pass tokens with ODBC Driver 18
                try:
                    conn = pyodbc.connect(conn_str, timeout=timeout, attrs_before={1256: token_struct})
                    if logger:
                        logger.info("Successfully connected using MSAL token via SQL_COPT_SS_ACCESS_TOKEN")
                    return conn
                except Exception as conn_err:
                    # Token connection failed - force a brand-new token from the refresh token
                    # (the first call returns the same in-memory cached token, which SQL just
                    # rejected, so we must bypass that cache), then retry once.
                    if logger:
                        logger.warning(f"Token-based connection failed: {type(conn_err).__name__}: {conn_err}; forcing token refresh and retrying")
                    access_token_2 = None
                    try:
                        from azure_token_cache import force_refresh_token
                        access_token_2 = force_refresh_token(user)
                    except Exception as refresh_err:
                        if logger:
                            logger.debug(f"force_refresh_token failed: {type(refresh_err).__name__}: {refresh_err}")
                    if not access_token_2:
                        # Silent only (do not open the Azure CLI browser here)
                        access_token_2 = get_cached_token_silent(user)
                    if access_token_2 and access_token_2 != access_token:
                        token_bytes_2 = access_token_2.encode('utf-16-le')
                        token_struct_2 = struct.pack(f"<I{len(token_bytes_2)}s", len(token_bytes_2), token_bytes_2)
                        try:
                            conn = pyodbc.connect(conn_str, timeout=timeout, attrs_before={1256: token_struct_2})
                            if logger:
                                logger.info("Connected using refreshed MSAL token")
                            return conn
                        except Exception as retry_err:
                            if logger:
                                logger.warning(f"Retry with refreshed token also failed: {type(retry_err).__name__}: {retry_err}")
                            conn_err = retry_err
                    raise RuntimeError(
                        "Cached token was rejected or expired, and a silent refresh did not resolve it. "
                        "Use 'Test Connection' (or sign in from another tab) to sign in again, then retry "
                        "(do not cancel the sign-in when it appears).\n"
                        f"Underlying SQL/ODBC error: {conn_err}"
                    ) from conn_err
        except ImportError:
            # MSAL library not available, fall back to interactive authentication
            if logger:
                logger.debug("MSAL not available, using ActiveDirectoryInteractive")
        except RuntimeError:
            raise
        except Exception as e:
            # Token fetch failed (e.g. no cache yet)
            if logger:
                logger.warning(f"Could not get cached MSAL token for {user}: {e}, falling back to interactive auth")
                logger.debug(f"Token fetch exception details: {type(e).__name__}: {e}", exc_info=True)
        
        # An existing `az login` session is fully silent and survives restarts, so prefer it
        # over any interactive flow. Skipped automatically when the CLI is absent.
        try:
            from azure_token_cache import get_token_via_azure_cli

            cli_token = get_token_via_azure_cli()
        except Exception as cli_err:
            cli_token = None
            if logger:
                logger.debug(f"Azure CLI token unavailable: {cli_err}")
        if cli_token:
            token_bytes = cli_token.encode("utf-16-le")
            token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
            try:
                conn = pyodbc.connect(base, timeout=timeout, attrs_before={1256: token_struct})
                if logger:
                    logger.info("Connected using Azure CLI session token via SQL_COPT_SS_ACCESS_TOKEN")
                return conn
            except Exception as cli_conn_err:
                if logger:
                    logger.debug(f"Azure CLI token rejected by SQL, continuing: {cli_conn_err}")

        # SSMS-style sign-in: try the Windows WAM broker first (registered/compliant device +
        # SQL tooling app id) so Conditional Access policies that block a plain browser sign-in
        # (AADSTS53003) are satisfied. Pass the resulting token via SQL_COPT_SS_ACCESS_TOKEN.
        try:
            from azure_token_cache import get_sql_token_via_broker

            broker_token = get_sql_token_via_broker(
                username=user, log=(logger.info if logger else None)
            )
        except Exception as broker_err:
            broker_token = None
            if logger:
                logger.debug(f"Broker sign-in unavailable: {broker_err}")
        if broker_token:
            if logger:
                logger.info("Connected using WAM broker token (SSMS-style) via SQL_COPT_SS_ACCESS_TOKEN")
            token_bytes = broker_token.encode("utf-16-le")
            token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
            return pyodbc.connect(base, timeout=timeout, attrs_before={1256: token_struct})

        # Fallback to the ODBC driver's own interactive sign-in (also SSMS-like).
        if logger:
            logger.info(f"Using ActiveDirectoryInteractive authentication for {user}")
        conn_str = base + f"UID={user};Authentication=ActiveDirectoryInteractive;"
        if logger:
            logger.debug(f"Connection string (masked): {conn_str.split('UID=')[0]}UID=***;Authentication=ActiveDirectoryInteractive;")
        return pyodbc.connect(conn_str, timeout=timeout)

    if auth in ("azure_cli", "device_code"):
        # Both produce an Azure AD access token that we pass via SQL_COPT_SS_ACCESS_TOKEN (1256),
        # the same mechanism as entra_mfa. No UID/PWD/Authentication in the connection string.
        import sys
        from pathlib import Path
        root_dir = Path(__file__).parent.parent.parent
        root_str = str(root_dir)
        if root_str not in sys.path:
            sys.path.insert(0, root_str)
        access_token: Optional[str] = None
        if auth == "azure_cli":
            try:
                from azure_token_cache import get_token_via_azure_cli
            except ImportError as e:
                raise RuntimeError(f"azure-identity not available for Azure CLI auth: {e}")
            access_token = get_token_via_azure_cli()
            if not access_token:
                # No az login session — fall back to the SSMS-style WAM broker so the user
                # isn't forced to open a terminal.
                try:
                    from azure_token_cache import get_sql_token_via_broker

                    access_token = get_sql_token_via_broker(
                        username=user or None, log=(logger.info if logger else None)
                    )
                    if access_token and logger:
                        logger.info("Azure CLI not signed in; used the Windows broker (SSMS-style) instead")
                except Exception:
                    access_token = None
            if not access_token:
                raise RuntimeError(
                    "Could not sign in. Either run 'az login' in a terminal for Azure CLI auth, "
                    "or switch the Authentication to 'Microsoft account (with MFA)' (recommended) "
                    "or 'SQL Server login'."
                )
            if logger:
                logger.info("Using Azure CLI / broker token via SQL_COPT_SS_ACCESS_TOKEN")
        else:  # device_code
            try:
                from azure_token_cache import get_token_device_code
            except ImportError as e:
                raise RuntimeError(f"msal not available for device code auth: {e}")
            access_token = get_token_device_code(
                user or "", log=(logger.info if logger else None)
            )
            if not access_token:
                raise RuntimeError(
                    "Device code sign-in did not complete. Retry and enter the code shown in the log."
                )
            if logger:
                logger.info("Using device code token via SQL_COPT_SS_ACCESS_TOKEN")
        token_bytes = access_token.encode("utf-16-le")
        token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
        return pyodbc.connect(base, timeout=timeout, attrs_before={1256: token_struct})

    # For other auth types, use normal connection string
    conn_str = build_conn_str(server, db, user, driver, auth, password)
    return pyodbc.connect(conn_str, timeout=timeout)


def connect_with_token(
    server: str,
    db: str,
    driver: str,
    access_token: str,
    timeout: int = 30,
) -> pyodbc.Connection:
    """
    Connect to SQL Server using MSAL access token via SQL_COPT_SS_ACCESS_TOKEN.
    
    ODBC Driver 18 doesn't support AccessToken= in connection strings.
    Instead, we use the SQL_COPT_SS_ACCESS_TOKEN connection attribute (1256).
    
    Args:
        server: Server name/address
        db: Database name
        driver: ODBC driver name
        access_token: Azure AD access token (from MSAL)
        timeout: Connection timeout in seconds
    
    Returns:
        pyodbc.Connection object
    """
    # Build connection string WITHOUT UID, PWD, or Authentication when using token attribute
    conn_str = f"Driver={{{driver}}};Server={server};Database={db};Encrypt=yes;TrustServerCertificate=no;"
    
    # SQL_COPT_SS_ACCESS_TOKEN = 1256
    # Token must be encoded as UTF-16-LE bytes and packed in struct: <I (4-byte length) + bytes
    token_bytes = access_token.encode('utf-16-le')
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    
    # Connect using attrs_before to pass token
    return pyodbc.connect(conn_str, timeout=timeout, attrs_before={1256: token_struct})


def build_conn_str_and_token(
    server: str,
    db: str,
    user: str,
    driver: str,
    auth: str,
    password: Optional[str],
) -> Tuple[str, Optional[str], Optional[Dict[int, bytes]]]:
    """
    Build connection string and optionally prepare token for SQL_COPT_SS_ACCESS_TOKEN.
    
    Returns:
        Tuple of (connection_string, access_token, attrs_before_dict)
        - If token is available: (conn_str_without_auth, token_string, attrs_before_dict)
        - If no token: (conn_str_with_auth, None, None)
    """
    auth = (auth or "").strip().lower()
    base = f"Driver={{{driver}}};Server={server};Database={db};Encrypt=yes;TrustServerCertificate=no;"
    
    if auth == "entra_mfa":
        if not user:
            raise ValueError("For entra_mfa auth, user (UPN/email) is required.")
        
        # Try to get cached MSAL token first (persists across app restarts)
        try:
            # Try importing from root level (azure_token_cache.py)
            import sys
            from pathlib import Path
            root_dir = Path(__file__).parent.parent.parent
            root_str = str(root_dir)
            if root_str not in sys.path:
                sys.path.insert(0, root_str)
            
            from azure_token_cache import get_cached_token
            
            access_token = get_cached_token(user, refresh_if_expiring_soon=True)
            if access_token:
                # Return connection string WITHOUT auth params, token, and attrs_before dict
                # Caller should use connect_with_token() or pyodbc.connect(..., attrs_before={1256: token_struct})
                token_bytes = access_token.encode('utf-16-le')
                token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
                return base, access_token, {1256: token_struct}
        except ImportError:
            # MSAL library not available, fall back to interactive authentication
            pass
        except Exception as e:
            # Token fetch failed
            logger = logging.getLogger(__name__)
            logger.debug(f"Could not get cached MSAL token for {user}: {e}, falling back to interactive auth")
        
        # Fallback to interactive authentication
        return base + f"UID={user};Authentication=ActiveDirectoryInteractive;", None, None
    
    # For other auth types, return normal connection string
    if auth == "entra_password":
        if not user or not password:
            raise ValueError("For entra_password auth, user and password are required.")
        return base + f"UID={user};PWD={password};Authentication=ActiveDirectoryPassword;", None, None
    
    if auth == "sql":
        if not user or not password:
            raise ValueError("For sql auth, user and password are required (or set env variable).")
        return base + f"UID={user};PWD={password};", None, None
    
    if auth == "windows":
        return base + "Trusted_Connection=yes;", None, None
    
    raise ValueError(f"Unknown auth type '{auth}'. Use: entra_mfa | entra_password | sql | windows")


def _db2_jdbc_search_roots() -> List[Path]:
    """Locations that may contain a bundled db2jcc4.jar (no network download)."""
    roots: List[Path] = []
    env = (os.environ.get("DB2_JDBC_DRIVER_PATH") or "").strip()
    if env:
        p = Path(env)
        roots.append(p if p.suffix.lower() == ".jar" else p)

    # PyInstaller onefile/onedir bundle
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        roots.append(Path(meipass) / "drivers")
        roots.append(Path(meipass) / "jdbc_drivers")

    # Next to frozen exe
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        roots.append(exe_dir / "drivers")
        roots.append(exe_dir)

    # Package / source layouts
    pkg_root = Path(__file__).resolve().parent.parent.parent  # azure_migration_tool/
    roots.extend(
        [
            pkg_root / "drivers",
            pkg_root / "jdbc_drivers",
            Path.cwd() / "drivers",
            Path.cwd() / "jdbc_drivers",
            Path(r"C:\Program Files\IBM\SQLLIB\java"),
            Path(r"C:\IBM\SQLLIB\java"),
        ]
    )
    # Dedupe while preserving order
    seen = set()
    out: List[Path] = []
    for r in roots:
        key = str(r).lower()
        if key not in seen:
            seen.add(key)
            out.append(r)
    return out


def ensure_db2_jdbc_driver(logger: Optional[logging.Logger] = None) -> Optional[str]:
    """
    Locate the bundled DB2 JDBC driver (db2jcc4.jar / jcc.jar).

    The jar must be embedded at build time under ``drivers/`` (exe / setup).
    This function does **not** download anything at runtime.
    """
    jdbc_jars = ("db2jcc4.jar", "db2jcc.jar", "jcc.jar")

    for root in _db2_jdbc_search_roots():
        try:
            if root.is_file() and root.suffix.lower() == ".jar":
                if logger:
                    logger.debug(f"Found JDBC driver: {root}")
                return str(root)
            if not root.is_dir():
                continue
            for jar in jdbc_jars:
                candidate = root / jar
                if candidate.is_file():
                    if logger:
                        logger.debug(f"Found JDBC driver: {candidate}")
                    return str(candidate)
        except Exception:
            continue

    if logger:
        logger.error(
            "DB2 JDBC driver not found. Rebuild the exe/setup with drivers/db2jcc4.jar bundled "
            "(run build_exe.py — it embeds the jar at build time)."
        )
    return None


def _ensure_java_for_db2_jdbc(logger: Optional[logging.Logger] = None) -> Tuple[bool, str]:
    """Locate Java (bundled or system) and set JAVA_HOME for JPype."""
    try:
        from setup.auto_setup import DependencyChecker

        ok, msg = DependencyChecker().check_java()
    except Exception as exc:
        ok, msg = False, str(exc)
    if logger:
        if ok:
            logger.info("DB2 JDBC Java: %s", msg)
        else:
            logger.warning("DB2 JDBC Java not ready: %s", msg)
    return ok, msg


def _jpype_jvm_path() -> Optional[str]:
    """Prefer JVM next to JAVA_HOME (bundled installer Java or user JDK)."""
    java_home = (os.environ.get("JAVA_HOME") or "").strip()
    if not java_home:
        return None
    candidates = [
        Path(java_home) / "bin" / "server" / "jvm.dll",
        Path(java_home) / "jre" / "bin" / "server" / "jvm.dll",
        Path(java_home) / "lib" / "server" / "libjvm.so",
        Path(java_home) / "lib" / "server" / "libjvm.dylib",
    ]
    for path in candidates:
        if path.is_file():
            return str(path)
    return None


def connect_to_db2_resilient(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    timeout: int = 30,
    logger: Optional[logging.Logger] = None,
):
    """
    Connect to DB2: JDBC first (bundled db2jcc4.jar), then ODBC fallback.
    Matches the rest of the GUI (Legacy validation, connection tests).
    """
    errors: List[str] = []
    try:
        return connect_to_db2_jdbc(
            host, port, database, user, password, timeout=timeout, logger=logger
        )
    except Exception as exc:
        errors.append(f"JDBC: {exc}")
    try:
        return connect_to_db2(
            host, port, database, user, password, timeout=timeout, logger=logger
        )
    except Exception as exc:
        errors.append(f"ODBC: {exc}")
    raise RuntimeError(
        "DB2 connection failed (tried JDBC then ODBC).\n\n"
        + "\n\n".join(errors)
        + "\n\nFor JDBC: bundled db2jcc4.jar + Java 11+ (installer can bundle Java). "
        "For ODBC: install IBM DB2 ODBC driver."
    )


def connect_to_db2_jdbc(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    timeout: int = 30,
    logger: Optional[logging.Logger] = None,
):
    """
    Connect to DB2 database using JDBC (JayDeBeApi).

    Requires: jaydebeapi, jpype1, Java JRE, and a bundled ``drivers/db2jcc4.jar``
    (no runtime download).

    Args:
        host: DB2 server hostname
        port: DB2 server port (typically 50000)
        database: Database name
        user: Username
        password: Password
        timeout: Connection timeout in seconds
        logger: Optional logger for debug messages

    Returns:
        JayDeBeApi connection object (DB-API 2.0 compatible)

    Raises:
        ImportError: If jaydebeapi or jpype1 not installed
        RuntimeError: If JDBC driver not found or connection fails
    """
    try:
        import jaydebeapi
        import jpype
    except ImportError as e:
        error_msg = f"JDBC packages not installed: {e}. Run: pip install jaydebeapi jpype1"
        if logger:
            logger.error(error_msg)
        raise ImportError(error_msg)

    jar_path = ensure_db2_jdbc_driver(logger)

    if not jar_path:
        error_msg = (
            "DB2 JDBC driver (db2jcc4.jar) is not bundled with this build. "
            "Use an installer/exe built with drivers/db2jcc4.jar embedded, "
            "or set DB2_JDBC_DRIVER_PATH to the jar path."
        )
        if logger:
            logger.error(error_msg)
        raise RuntimeError(error_msg)

    if logger:
        logger.debug(f"Using JDBC driver: {jar_path}")

    # JDBC connection URL
    jdbc_url = f"jdbc:db2://{host}:{port}/{database}"

    if logger:
        logger.debug(f"JDBC URL: {jdbc_url}")
        logger.debug(f"Connecting as user: {user}")

    java_ok, java_msg = _ensure_java_for_db2_jdbc(logger)
    if not java_ok:
        raise RuntimeError(
            f"Java 11+ is required for DB2 JDBC. {java_msg} "
            "Run the installer with Java bundled, or set JAVA_HOME."
        )

    path_for_cp = jar_path.replace("\\", "/")
    if " " in path_for_cp:
        classpath_arg = f'-Djava.class.path="{path_for_cp}"'
    else:
        classpath_arg = f"-Djava.class.path={path_for_cp}"

    try:
        if not jpype.isJVMStarted():
            if logger:
                logger.debug("Starting JVM...")
            jvm_path = _jpype_jvm_path() or jpype.getDefaultJVMPath()
            jpype.startJVM(jvm_path, classpath_arg)
        try:
            jpype.JClass("com.ibm.db2.jcc.DB2Driver")
        except (TypeError, Exception) as driver_err:
            raise RuntimeError(
                "The Java runtime started without the DB2 JDBC driver on its classpath. "
                "Restart the application (do not open Legacy DB2 tools first in the same session), "
                "or set DB2_JDBC_DRIVER_PATH to db2jcc4.jar before launch."
            ) from driver_err

        # Connect
        if logger:
            logger.debug("Attempting JDBC connection...")
        conn = jaydebeapi.connect(
            "com.ibm.db2.jcc.DB2Driver",
            jdbc_url,
            [user, password],
            jar_path
        )
        # Leave autocommit ON by default so short connect/probe/close paths work.
        # Long extracts call _prepare_db2_jdbc_conn() to disable autocommit when needed.

        if logger:
            logger.info(f"Successfully connected to DB2: {host}:{port}/{database}")

        return conn

    except Exception as e:
        error_details = str(e)
        if logger:
            logger.error(f"DB2 JDBC connection failed: {error_details}")
        raise RuntimeError(f"DB2 JDBC connection failed: {error_details}")


def check_db2_driver() -> Tuple[bool, Optional[str]]:
    """
    Check if a DB2 ODBC driver is available.
    
    Returns:
        Tuple of (is_available, driver_name or None)
    """
    try:
        drivers = pyodbc.drivers()
    except Exception:
        return False, None
    
    # Common DB2 driver names
    preferred = [
        "IBM DB2 ODBC DRIVER",
        "IBM DB2 ODBC DRIVER - DB2COPY1",
        "IBM DB2 ODBC DRIVER - DB2COPY2",
        "DB2",
    ]
    
    for name in preferred:
        if name in drivers:
            return True, name
    
    # Check for any driver containing "DB2"
    for d in drivers:
        if "DB2" in d.upper():
            return True, d
    
    return False, None


def build_db2_conn_str(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    driver: str,
) -> str:
    """
    Build ODBC connection string for DB2.
    
    Args:
        host: DB2 server hostname
        port: DB2 server port (typically 50000)
        database: Database name (can be empty)
        user: Username
        password: Password
        driver: ODBC driver name
    
    Returns:
        Connection string
    """
    # DB2 connection string format
    # Driver={IBM DB2 ODBC DRIVER};Database=database;Hostname=host;Port=port;UID=user;PWD=password;
    # Note: Some DB2 drivers may use different parameter names
    if database:
        return f"Driver={{{driver}}};Database={database};Hostname={host};Port={port};UID={user};PWD={password};"
    else:
        # Without database name
        return f"Driver={{{driver}}};Hostname={host};Port={port};UID={user};PWD={password};"


def connect_to_db2(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    driver: Optional[str] = None,
    timeout: int = 30,
    logger: Optional[logging.Logger] = None,
) -> pyodbc.Connection:
    """
    Connect to DB2 database.
    
    Args:
        host: DB2 server hostname
        port: DB2 server port (typically 50000)
        database: Database name (can be empty for some DB2 setups)
        user: Username
        password: Password
        driver: ODBC driver name (auto-detected if not provided)
        timeout: Connection timeout in seconds
        logger: Optional logger for debug messages
    
    Returns:
        pyodbc.Connection object
    
    Raises:
        RuntimeError: If no DB2 driver is found
        pyodbc.Error: If connection fails
    """
    # Validate inputs
    if not host or not host.strip():
        raise ValueError(f"Host cannot be empty. Received: '{host}'")
    if not port or port <= 0:
        raise ValueError(f"Port must be a positive integer. Received: {port}")
    if not user or not user.strip():
        raise ValueError(f"Username cannot be empty. Received: '{user}'")
    if not password:
        raise ValueError("Password cannot be empty")
    
    host = host.strip()
    database = database.strip() if database else ""
    user = user.strip()
    
    # Auto-detect driver if not provided
    if not driver:
        is_available, detected_driver = check_db2_driver()
        if not is_available:
            error_msg = (
                "No DB2 ODBC driver found.\n\n"
                "Please install IBM DB2 ODBC Driver:\n"
                "https://www.ibm.com/products/db2/drivers"
            )
            if logger:
                logger.error(error_msg)
            raise RuntimeError(error_msg)
        driver = detected_driver
        if logger:
            logger.info(f"Using DB2 ODBC driver: {driver}")
    
    # Build connection string
    # Note: Some DB2 setups allow empty database name
    if database:
        conn_str = build_db2_conn_str(host, port, database, user, password, driver)
    else:
        # Try without database name (some DB2 setups allow this)
        conn_str = f"Driver={{{driver}}};Hostname={host};Port={port};UID={user};PWD={password};"
    
    if logger:
        logger.debug(f"Connecting to DB2: {host}:{port}/{database if database else '(no database)'} as {user}")
        logger.debug(f"Connection string (masked): Driver={{{driver}}};Hostname={host};Port={port};UID=***;PWD=***;")
        if database:
            logger.debug(f"Database: {database}")
    
    # Connect to DB2
    try:
        conn = pyodbc.connect(conn_str, timeout=timeout)
        if logger:
            logger.info(f"Successfully connected to DB2: {host}:{port} as {user}")
        return conn
    except pyodbc.Error as e:
        error_details = str(e)
        if logger:
            logger.error(f"Failed to connect to DB2: {error_details}")
            logger.error(f"Connection string used: Driver={{{driver}}};Hostname={host};Port={port};UID={user};PWD=***;")
        # Re-raise with more context
        raise pyodbc.Error(f"DB2 connection failed: {error_details}")
    except Exception as e:
        error_details = str(e)
        if logger:
            logger.error(f"Unexpected error connecting to DB2: {error_details}")
        raise RuntimeError(f"DB2 connection failed: {error_details}")

