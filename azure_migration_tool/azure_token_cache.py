# Author: Sa-tish Chauhan

"""
Azure AD Token Cache Utility

This module provides token caching for Azure AD MFA authentication.
It authenticates once and caches the token locally for reuse across all database connections.
"""

import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional, Dict, Tuple
from datetime import datetime, timezone

try:
    from msal import PublicClientApplication, SerializableTokenCache
except ImportError:
    print("Warning: msal library not installed. Install with: pip install msal")
    print("Token caching will not be available.")
    PublicClientApplication = None
    SerializableTokenCache = None


# Azure AD configuration for SQL Database
SQL_DATABASE_SCOPE = "https://database.windows.net/.default"
# Azure Database for MySQL flexible server (Microsoft Entra)
MYSQL_DATABASE_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"

# Well-known Microsoft public client ID for Azure services (works across all tenants)
# This is the client ID used by Azure CLI and other Microsoft tools
# Users can override this by setting AZURE_CLIENT_ID environment variable
DEFAULT_AZURE_CLIENT_ID = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"  # Microsoft Azure CLI client ID (public, multi-tenant)

# Get client ID from environment variable or use default
AZURE_CLIENT_ID = os.environ.get("AZURE_CLIENT_ID", DEFAULT_AZURE_CLIENT_ID)


# Tokens are reused in-process until 5 minutes before expiry so a migration that opens
# many connections does not re-enter MSAL (or re-spawn `az`) for every one of them.
_TOKEN_EXPIRY_BUFFER_SECONDS = 300

_cli_lock = threading.Lock()
_cli_credential: Optional[Any] = None
_cli_token_cache: Dict[str, Tuple[float, str]] = {}


def get_token_via_azure_cli(scope: str = SQL_DATABASE_SCOPE) -> Optional[str]:
    """Get a SQL access token from an existing ``az login`` session (no prompt).

    Returns the access token string, or None if Azure CLI is not installed / not signed in.
    This is the most reliable way to avoid repeated MFA prompts: sign in once with
    ``az login`` and every connection reuses (and silently refreshes) that session.

    The credential and its tokens are cached, so ``az`` is not spawned per connection.
    """
    global _cli_credential

    now = time.time()
    with _cli_lock:
        hit = _cli_token_cache.get(scope)
        if hit is not None and now < hit[0] - _TOKEN_EXPIRY_BUFFER_SECONDS:
            return hit[1]
        try:
            from azure.identity import AzureCliCredential
        except ImportError:
            return None
        try:
            if _cli_credential is None:
                _cli_credential = AzureCliCredential()
            token = _cli_credential.get_token(scope)
        except Exception:
            return None
        if token and token.token:
            _cli_token_cache[scope] = (float(token.expires_on), token.token)
            return token.token
    return None


# Public client id used by the SQL Server tooling / drivers (SSMS, ODBC, ADO.NET) for
# Microsoft Entra interactive auth. Using it (instead of the Azure CLI app id) makes the
# tool present the same application identity SSMS uses.
SQL_TOOLS_CLIENT_ID = "a94f9c62-97fe-4d19-b06d-472bed8d2bcf"


def _foreground_window_handle() -> int:
    """Best-effort parent window handle for the WAM broker (0 if unavailable)."""
    try:
        import ctypes

        hwnd = ctypes.windll.user32.GetForegroundWindow()
        if not hwnd:
            hwnd = ctypes.windll.kernel32.GetConsoleWindow()
        return int(hwnd or 0)
    except Exception:
        return 0


# Persistent MSAL cache name for SQL tokens. Kept separate from the management-plane
# cache ("azure_migration_tool") because this uses the SQL tooling app id and scope.
_SQL_TOKEN_CACHE_NAME = "azure_migration_tool_sql"

# Bound the interactive wait so a sign-in the user never completes cannot hang the app
# forever (the library default is 300s).
_BROKER_INTERACTIVE_TIMEOUT_SECONDS = 180

_broker_lock = threading.Lock()
_broker_credentials: Dict[Tuple[Optional[str], Optional[str]], Any] = {}
_broker_token_cache: Dict[Tuple[str, Optional[str], Optional[str]], Tuple[float, str]] = {}
_mysql_browser_credentials: Dict[str, Any] = {}


def _sql_cache_persistence_options() -> Optional[Any]:
    """Persistent, encrypted token cache so sign-in survives restarts (None if unsupported)."""
    try:
        from azure.identity import TokenCachePersistenceOptions
    except ImportError:
        return None
    try:
        return TokenCachePersistenceOptions(name=_SQL_TOKEN_CACHE_NAME)
    except TypeError:
        return None


def _get_broker_credential(username: Optional[str], tenant_id: Optional[str]) -> Any:
    """Build (once per account) a broker credential backed by the persistent token cache."""
    key = (username or None, tenant_id or None)
    existing = _broker_credentials.get(key)
    if existing is not None:
        return existing

    from azure.identity.broker import InteractiveBrowserBrokerCredential

    # IMPORTANT: only ever use the SQL tooling app id (like SSMS/ODBC). We must NOT fall back
    # to the library default client id, which is the "Microsoft Azure CLI" app that
    # Conditional Access commonly blocks (AADSTS53003).
    kwargs: Dict[str, Any] = {
        "client_id": SQL_TOOLS_CLIENT_ID,
        "parent_window_handle": _foreground_window_handle(),
        "additionally_allowed_tenants": ["*"],
        "use_default_broker_account": not username,
        "timeout": _BROKER_INTERACTIVE_TIMEOUT_SECONDS,
    }
    options = _sql_cache_persistence_options()
    if options is not None:
        kwargs["cache_persistence_options"] = options
    if username:
        kwargs["login_hint"] = username
    if tenant_id:
        kwargs["tenant_id"] = tenant_id

    try:
        credential = InteractiveBrowserBrokerCredential(**kwargs)
    except TypeError:
        for optional_kwarg in (
            "timeout",
            "cache_persistence_options",
            "login_hint",
            "use_default_broker_account",
        ):
            kwargs.pop(optional_kwarg, None)
        credential = InteractiveBrowserBrokerCredential(**kwargs)

    _broker_credentials[key] = credential
    return credential


def get_aad_token_via_broker(
    scope: str,
    username: Optional[str] = None,
    tenant_id: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
) -> Optional[str]:
    """Acquire an access token via the Windows WAM broker for the given resource scope."""
    log = log or (lambda _m: None)
    key = (scope, username or None, tenant_id or None)
    now = time.time()

    with _broker_lock:
        hit = _broker_token_cache.get(key)
        if hit is not None and now < hit[0] - _TOKEN_EXPIRY_BUFFER_SECONDS:
            return hit[1]
        try:
            credential = _get_broker_credential(username, tenant_id)
        except ImportError:
            return None
        except Exception as e:
            log(f"(broker sign-in unavailable: {e})")
            return None
        try:
            token = credential.get_token(scope)
        except Exception as e:
            _broker_credentials.pop((username or None, tenant_id or None), None)
            log(f"(broker sign-in unavailable: {e})")
            return None
        if token and token.token:
            _broker_token_cache[key] = (float(token.expires_on), token.token)
            return token.token
    return None


def get_sql_token_via_broker(
    username: Optional[str] = None,
    tenant_id: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
) -> Optional[str]:
    """
    Acquire a SQL access token via the Windows WAM broker — the same sign-in SSMS uses.
    """
    return get_aad_token_via_broker(
        SQL_DATABASE_SCOPE, username=username, tenant_id=tenant_id, log=log
    )


class AzureTokenCache:
    """Manages Azure AD token caching for SQL Database connections."""
    
    def __init__(self, cache_file: Optional[str] = None):
        """
        Initialize token cache.
        
        Args:
            cache_file: Path to token cache file (default: .azure_token_cache.json in user's home)
        """
        if PublicClientApplication is None:
            raise ImportError("msal library is required. Install with: pip install msal")
        
        self.cache_file = cache_file or str(Path.home() / ".azure_token_cache.json")
        self.token_cache = SerializableTokenCache()
        
        # Load existing cache if available
        if os.path.exists(self.cache_file):
            try:
                with open(self.cache_file, 'r', encoding='utf-8') as f:
                    cache_data = f.read()
                    if cache_data:
                        self.token_cache.deserialize(cache_data)
                        print(f"Loaded token cache from: {self.cache_file}")
            except Exception as e:
                print(f"Warning: Could not load token cache: {e}")
                import traceback
                traceback.print_exc()
        
        self.app = None
        self._cached_token: Optional[Dict] = None
        self._username: Optional[str] = None
        
        # Try to load cached token from separate file for quick access
        token_cache_file = self.cache_file.replace('.json', '_token.json')
        if os.path.exists(token_cache_file):
            try:
                with open(token_cache_file, 'r', encoding='utf-8') as f:
                    token_data = json.load(f)
                    cached_token = token_data.get('token')
                    if cached_token and self._is_token_valid(cached_token):
                        self._cached_token = cached_token
                        self._username = token_data.get('username')
                        expires_in = int((cached_token.get('expires_on', 0) - time.time()) / 60)
                        if expires_in > 0:
                            print(f"Loaded valid cached token (expires in {expires_in} minutes)")
            except Exception as e:
                # Ignore errors loading token file - will use MSAL cache instead
                pass
    
    def get_token(self, username: str, tenant_id: Optional[str] = None, refresh_if_expiring_soon: bool = True) -> Optional[str]:
        """
        Get access token for SQL Database. Uses cached token if available and valid.
        Tokens are cached persistently across script runs.
        
        Args:
            username: User principal name (email)
            tenant_id: Azure AD tenant ID (optional, will use common endpoint if not provided)
            refresh_if_expiring_soon: If True, proactively refresh token when < 5 minutes remaining (default: True)
        
        Returns:
            Access token string, or None if authentication failed
        """
        self._username = username
        
        # Check if we have a valid in-memory cached token
        if self._cached_token:
            expires_in = int((self._cached_token.get('expires_on', 0) - time.time()) / 60)
            
            # If token is still valid and not expiring soon, use it
            if expires_in > 5:
                print(f"Using cached token (expires in {expires_in} minutes)")
                return self._cached_token.get('access_token')
            
            # If token is expiring soon (< 5 minutes) and refresh_if_expiring_soon is True, refresh proactively
            if refresh_if_expiring_soon and expires_in > 0:
                print(f"Token expiring soon ({expires_in} minutes). Proactively refreshing...")
                # Try to refresh silently using refresh token
                refreshed_token = self._refresh_token_silent(username, tenant_id)
                if refreshed_token:
                    return refreshed_token
                # If silent refresh failed, continue to normal flow
            elif expires_in <= 0:
                print(f"Token expired (expired {abs(expires_in)} minutes ago). Will refresh...")
        
        # Initialize app first (needed to check accounts and use cache)
        authority = f"https://login.microsoftonline.com/{tenant_id}" if tenant_id else "https://login.microsoftonline.com/common"
        if self.app is None:
            self.app = PublicClientApplication(
                client_id=AZURE_CLIENT_ID,
                authority=authority,
                token_cache=self.token_cache
            )
        
        # Try to get token from persistent cache (silent acquisition)
        accounts = self._get_accounts()
        print(f"Checking token cache... Found {len(accounts)} cached account(s)")
        
        if accounts:
            # Try to find account matching the username
            matching_account = None
            for account in accounts:
                account_username = account.get('username', '').lower()
                if account_username == username.lower():
                    matching_account = account
                    break
            
            # Use matching account, or first account if no match
            account_to_use = matching_account or accounts[0]
            print(f"Attempting silent token acquisition for account: {account_to_use.get('username', 'unknown')}")
            
            # Try to acquire token silently first (uses cached refresh token)
            result = self.app.acquire_token_silent(
                scopes=[SQL_DATABASE_SCOPE],
                account=account_to_use
            )
            
            if result and 'access_token' in result:
                # Check if expires_on is set, if not calculate from expires_in
                if 'expires_on' not in result or result.get('expires_on', 0) == 0:
                    # MSAL sometimes returns 'expires_in' (seconds from now) instead of 'expires_on' (Unix timestamp)
                    expires_in_seconds = result.get('expires_in', 3600)  # Default 1 hour
                    result['expires_on'] = time.time() + expires_in_seconds
                
                self._cached_token = result
                self._save_cache()
                expires_in = int((result.get('expires_on', 0) - time.time()) / 60)
                if expires_in > 0:
                    print(f"[OK] Using cached token from previous session (expires in {expires_in} minutes)")
                    return result['access_token']
                else:
                    print(f"Token expired (expired {abs(expires_in)} minutes ago). Will refresh...")
            elif result and 'error' in result:
                # Token expired or invalid, will need to re-authenticate
                error_code = result.get('error', 'unknown')
                error_desc = result.get('error_description', '')
                print(f"Token acquisition failed: {error_code} - {error_desc}")
                if 'expired' in error_code.lower() or 'invalid_grant' in error_code.lower():
                    print("Token expired. Will re-authenticate.")
                else:
                    print("Will re-authenticate to get fresh token.")
        else:
            print("No cached accounts found. Will need to authenticate interactively.")
        
        # If silent acquisition failed, do interactive authentication
        return self._acquire_token_interactive(username, tenant_id)
    
    def _acquire_token_interactive(self, username: str, tenant_id: Optional[str] = None) -> Optional[str]:
        """Acquire token interactively (will prompt for MFA)."""
        authority = f"https://login.microsoftonline.com/{tenant_id}" if tenant_id else "https://login.microsoftonline.com/common"
        
        if self.app is None:
            self.app = PublicClientApplication(
                client_id=AZURE_CLIENT_ID,
                authority=authority,
                token_cache=self.token_cache
            )
        
        print(f"\n{'='*80}")
        print("Azure AD Authentication Required")
        print(f"User: {username}")
        print("You will be prompted to authenticate with MFA.")
        print(f"{'='*80}\n")
        
        try:
            result = self.app.acquire_token_interactive(
                scopes=[SQL_DATABASE_SCOPE],
                login_hint=username
            )
        except Exception as e:
            error_msg = str(e)
            if "AADSTS700016" in error_msg or "application" in error_msg.lower() and "not found" in error_msg.lower():
                print(f"\n[WARN] Authentication Error: The application ID '{AZURE_CLIENT_ID}' is not registered in your tenant.")
                print(f"   This can happen if your organization restricts which applications can be used.")
                print(f"\n   Solutions:")
                print(f"   1. Contact your Azure AD administrator to register this application ID")
                print(f"   2. Or set a custom client ID via environment variable:")
                print(f"      set AZURE_CLIENT_ID=your-client-id")
                print(f"   3. Or use a registered application ID from your tenant")
                print(f"\n   Current client ID: {AZURE_CLIENT_ID}")
            raise
        
        if 'access_token' in result:
            # Check if expires_on is set, if not calculate from expires_in
            if 'expires_on' not in result or result.get('expires_on', 0) == 0:
                # MSAL sometimes returns 'expires_in' (seconds from now) instead of 'expires_on' (Unix timestamp)
                expires_in_seconds = result.get('expires_in', 3600)  # Default 1 hour
                result['expires_on'] = time.time() + expires_in_seconds
            
            self._cached_token = result
            # Force save cache immediately after authentication
            # MSAL automatically updates the token_cache, so we just need to save it
            self._save_cache()
            
            # Double-check: ensure MSAL cache is saved (sometimes has_state_changed doesn't trigger)
            try:
                cache_dir = Path(self.cache_file).parent
                cache_dir.mkdir(parents=True, exist_ok=True)
                with open(self.cache_file, 'w', encoding='utf-8') as f:
                    f.write(self.token_cache.serialize())
            except Exception as e:
                print(f"Warning: Could not save MSAL cache: {e}")
            
            expires_in = int((result.get('expires_on', 0) - time.time()) / 60)
            print(f"[OK] Authentication successful. Token cached for future use (expires in {max(0, expires_in)} minutes).\n")
            print(f"Token cache files saved:")
            print(f"  - MSAL cache: {self.cache_file}")
            print(f"  - Token file: {self.cache_file.replace('.json', '_token.json')}")
            print(f"Next run will use cached token automatically (no MFA prompt needed).\n")
            return result['access_token']
        else:
            error = result.get('error_description', result.get('error', 'Unknown error'))
            error_code = result.get('error', '')
            
            print(f"[FAIL] Authentication failed: {error}\n")
            
            # Provide helpful error messages for common issues
            if "AADSTS700016" in error or ("application" in error.lower() and "not found" in error.lower()):
                print(f"[WARN] The application ID '{AZURE_CLIENT_ID}' is not registered in your tenant.")
                print(f"\n   Solutions:")
                print(f"   1. Contact your Azure AD administrator to register this application ID")
                print(f"   2. Or set a custom client ID via environment variable:")
                print(f"      set AZURE_CLIENT_ID=your-client-id")
                print(f"   3. Or use a registered application ID from your tenant")
                print(f"\n   Current client ID: {AZURE_CLIENT_ID}")
                print(f"   You can find registered applications in Azure Portal:")
                print(f"   Azure Active Directory > App registrations\n")
            
            return None
    
    def _get_accounts(self) -> list:
        """Get cached accounts from token cache."""
        if self.app is None:
            # Initialize app if not already done (needed to read cache)
            authority = "https://login.microsoftonline.com/common"
            self.app = PublicClientApplication(
                client_id=AZURE_CLIENT_ID,
                authority=authority,
                token_cache=self.token_cache
            )
        return self.app.get_accounts()
    
    def _refresh_token_silent(
        self,
        username: str,
        tenant_id: Optional[str] = None,
        force_refresh: bool = False,
    ) -> Optional[str]:
        """
        Proactively refresh token using silent acquisition (no browser prompt).
        This uses the cached refresh token to get a new access token.
        
        Args:
            username: User principal name (email)
            tenant_id: Azure AD tenant ID (optional)
            force_refresh: If True, bypass MSAL's cached access token and mint a new
                one from the refresh token (needed when SQL rejected a token that still
                looks unexpired by the local clock).
        
        Returns:
            New access token string, or None if refresh failed
        """
        # Initialize app if needed
        authority = f"https://login.microsoftonline.com/{tenant_id}" if tenant_id else "https://login.microsoftonline.com/common"
        if self.app is None:
            self.app = PublicClientApplication(
                client_id=AZURE_CLIENT_ID,
                authority=authority,
                token_cache=self.token_cache
            )
        
        # Get accounts from cache
        accounts = self._get_accounts()
        if not accounts:
            return None
        
        # Find matching account
        matching_account = None
        for account in accounts:
            account_username = account.get('username', '').lower()
            if account_username == username.lower():
                matching_account = account
                break
        
        account_to_use = matching_account or accounts[0]
        
        # Try silent token acquisition (uses refresh token). force_refresh=True forces
        # MSAL to hit AAD with the refresh token instead of returning a cached access token.
        result = self.app.acquire_token_silent(
            scopes=[SQL_DATABASE_SCOPE],
            account=account_to_use,
            force_refresh=force_refresh,
        )
        
        if result and 'access_token' in result:
            # Check if expires_on is set, if not calculate from expires_in
            if 'expires_on' not in result or result.get('expires_on', 0) == 0:
                expires_in_seconds = result.get('expires_in', 3600)
                result['expires_on'] = time.time() + expires_in_seconds
            
            self._cached_token = result
            self._save_cache()
            expires_in = int((result.get('expires_on', 0) - time.time()) / 60)
            print(f"[OK] Token refreshed successfully (expires in {max(0, expires_in)} minutes)")
            return result['access_token']
        
        return None
    
    def get_valid_token(self, username: str, tenant_id: Optional[str] = None) -> Optional[str]:
        """
        Get a valid access token, proactively refreshing if expiring soon.
        This is the recommended method for long-running processes.
        
        Args:
            username: User principal name (email)
            tenant_id: Azure AD tenant ID (optional)
        
        Returns:
            Access token string, or None if authentication failed
        """
        return self.get_token(username, tenant_id, refresh_if_expiring_soon=True)

    def get_token_silent(self, username: str, tenant_id: Optional[str] = None) -> Optional[str]:
        """
        Return a cached / silently-refreshed access token, or None. NEVER prompts (no browser).

        Use this when the interactive sign-in should be delegated elsewhere (e.g. to the ODBC
        driver's ActiveDirectoryInteractive, which uses the SQL tooling app id that orgs allow),
        so we don't trigger a browser sign-in with the Azure CLI app id that Conditional Access
        may block (AADSTS53003).
        """
        self._username = username
        if self._cached_token:
            expires_in = int((self._cached_token.get("expires_on", 0) - time.time()) / 60)
            if expires_in > 5:
                return self._cached_token.get("access_token")
            refreshed = self._refresh_token_silent(username, tenant_id, force_refresh=False)
            if refreshed:
                return refreshed
            if expires_in > 0:
                return self._cached_token.get("access_token")
        return self._refresh_token_silent(username, tenant_id, force_refresh=False)

    def force_refresh(self, username: str, tenant_id: Optional[str] = None) -> Optional[str]:
        """
        Force a brand-new access token from the cached refresh token, silently (no browser).
        Use this when a previously handed-out token was rejected by the server even though
        the local clock says it is not yet expired. Returns None if the refresh token is
        gone/expired (caller should then do an interactive sign-in via 'Test Connection').
        """
        return self._refresh_token_silent(username, tenant_id, force_refresh=True)

    def acquire_token_device_code(
        self,
        username: str,
        tenant_id: Optional[str] = None,
        log: Optional[Callable[[str], None]] = None,
        scope: str = SQL_DATABASE_SCOPE,
    ) -> Optional[str]:
        """
        Sign in with the OAuth device code flow (no local browser popup required).

        Reuses a cached token silently when possible; otherwise shows a short code + URL via
        ``log`` for the user to enter in any browser, then blocks until sign-in completes.
        """
        log = log or (lambda _m: None)
        authority = f"https://login.microsoftonline.com/{tenant_id}" if tenant_id else "https://login.microsoftonline.com/common"
        if self.app is None:
            self.app = PublicClientApplication(
                client_id=AZURE_CLIENT_ID,
                authority=authority,
                token_cache=self.token_cache,
            )

        # Try silent first so we don't prompt when a usable token is already cached.
        accounts = self._get_accounts()
        if accounts:
            match = None
            for a in accounts:
                if username and a.get("username", "").lower() == username.lower():
                    match = a
                    break
            account = match or (accounts[0] if not username else None)
            result = self.app.acquire_token_silent(scopes=[scope], account=account) if account else None
            if result and "access_token" in result:
                if not result.get("expires_on"):
                    result["expires_on"] = time.time() + result.get("expires_in", 3600)
                if scope == SQL_DATABASE_SCOPE:
                    self._username = username
                    self._cached_token = result
                self._save_cache()
                return result["access_token"]

        flow = self.app.initiate_device_flow(scopes=[scope])
        if "user_code" not in flow:
            raise RuntimeError(
                "Could not start device code sign-in: "
                + str(flow.get("error_description") or flow.get("error") or flow)
            )
        # flow["message"] is a ready-made instruction like:
        # "To sign in, use a web browser to open https://microsoft.com/devicelogin and enter the code XXXX".
        log(flow.get("message") or f"Open {flow.get('verification_uri')} and enter code {flow.get('user_code')}")
        result = self.app.acquire_token_by_device_flow(flow)  # blocks until completed or timeout
        if result and "access_token" in result:
            if not result.get("expires_on"):
                result["expires_on"] = time.time() + result.get("expires_in", 3600)
            if scope == SQL_DATABASE_SCOPE:
                self._username = username
                self._cached_token = result
            self._save_cache()
            return result["access_token"]
        raise RuntimeError(
            "Device code sign-in failed: "
            + str(result.get("error_description") or result.get("error") or "unknown error")
        )
    
    def _is_token_valid(self, token: Dict) -> bool:
        """Check if token is still valid (not expired)."""
        if 'access_token' not in token:
            return False
        if 'expires_on' not in token:
            return False
        
        expires_on = token.get('expires_on', 0)
        # Add 5 minute buffer before expiry
        return expires_on > (time.time() + 300)
    
    def _save_cache(self):
        """Save token cache to file."""
        try:
            # Always save MSAL cache if it has changed
            if self.token_cache.has_state_changed:
                cache_dir = Path(self.cache_file).parent
                cache_dir.mkdir(parents=True, exist_ok=True)
                with open(self.cache_file, 'w', encoding='utf-8') as f:
                    f.write(self.token_cache.serialize())
                print(f"Saved MSAL token cache to: {self.cache_file}")
            
            # Also save the cached token separately for quick access
            if self._cached_token:
                token_cache_file = self.cache_file.replace('.json', '_token.json')
                cache_dir = Path(token_cache_file).parent
                cache_dir.mkdir(parents=True, exist_ok=True)
                with open(token_cache_file, 'w', encoding='utf-8') as f:
                    json.dump({
                        'token': self._cached_token,
                        'username': self._username,
                        'cached_at': datetime.now(timezone.utc).isoformat()
                    }, f, indent=2)
                print(f"Saved token to: {token_cache_file}")
        except Exception as e:
            print(f"Warning: Could not save token cache: {e}")
            import traceback
            traceback.print_exc()
    
    def clear_cache(self):
        """Clear the token cache."""
        self._cached_token = None
        self._username = None
        self.token_cache = SerializableTokenCache()
        # Drop the MSAL app too; it was bound to the old token_cache and would otherwise keep
        # returning the previous (possibly rejected) token. Rebuilt lazily on next get_token.
        self.app = None
        if os.path.exists(self.cache_file):
            try:
                os.remove(self.cache_file)
            except Exception as e:
                print(f"Warning: Could not remove cache file: {e}")
        # Also remove token cache file
        token_cache_file = self.cache_file.replace('.json', '_token.json')
        if os.path.exists(token_cache_file):
            try:
                os.remove(token_cache_file)
            except Exception as e:
                print(f"Warning: Could not remove token cache file: {e}")


# Global token cache instance
_token_cache: Optional[AzureTokenCache] = None


def get_cached_token(username: str, tenant_id: Optional[str] = None, cache_file: Optional[str] = None, refresh_if_expiring_soon: bool = True) -> Optional[str]:
    """
    Get cached Azure AD token for SQL Database authentication.
    
    This function authenticates once and caches the token for reuse.
    Subsequent calls will use the cached token if it's still valid.
    For long-running processes, tokens are proactively refreshed when expiring soon.
    
    Args:
        username: User principal name (email)
        tenant_id: Azure AD tenant ID (optional)
        cache_file: Path to cache file (optional)
        refresh_if_expiring_soon: If True, proactively refresh token when < 5 minutes remaining (default: True)
    
    Returns:
        Access token string, or None if authentication failed
    """
    global _token_cache
    
    if _token_cache is None:
        try:
            _token_cache = AzureTokenCache(cache_file=cache_file)
        except ImportError:
            print("Warning: msal not available. Token caching disabled.")
            return None
    
    return _token_cache.get_token(username, tenant_id, refresh_if_expiring_soon=refresh_if_expiring_soon)


def force_refresh_token(
    username: str,
    tenant_id: Optional[str] = None,
    cache_file: Optional[str] = None,
) -> Optional[str]:
    """
    Force a fresh SQL access token from the cached refresh token, silently (no browser).

    Use after a cached token was rejected by SQL Server. Returns a new access token, or
    None if a silent refresh is not possible (refresh token missing/expired) — in which
    case the user must sign in interactively (e.g. via 'Test Connection').
    """
    global _token_cache

    if _token_cache is None:
        try:
            _token_cache = AzureTokenCache(cache_file=cache_file)
        except ImportError:
            return None

    try:
        return _token_cache.force_refresh(username, tenant_id)
    except Exception:
        return None


def get_cached_token_silent(
    username: str,
    tenant_id: Optional[str] = None,
    cache_file: Optional[str] = None,
) -> Optional[str]:
    """Silent-only SQL token (no prompt): Azure CLI session, broker cache, then MSAL disk cache."""
    cli = get_token_via_azure_cli()
    if cli:
        return cli

    key = (SQL_DATABASE_SCOPE, username or None, tenant_id or None)
    now = time.time()
    with _broker_lock:
        hit = _broker_token_cache.get(key)
        if hit is not None and now < hit[0] - _TOKEN_EXPIRY_BUFFER_SECONDS:
            return hit[1]

    global _token_cache

    if _token_cache is None:
        try:
            _token_cache = AzureTokenCache(cache_file=cache_file)
        except ImportError:
            return None
    try:
        return _token_cache.get_token_silent(username, tenant_id)
    except Exception:
        return None


def get_token_device_code(
    username: str,
    tenant_id: Optional[str] = None,
    cache_file: Optional[str] = None,
    log: Optional[Callable[[str], None]] = None,
    scope: str = SQL_DATABASE_SCOPE,
) -> Optional[str]:
    """
    Get an access token using the device code flow (shared cache), showing the code via ``log``.
    Returns the access token, or None on failure.
    """
    global _token_cache

    if _token_cache is None:
        try:
            _token_cache = AzureTokenCache(cache_file=cache_file)
        except ImportError:
            return None

    try:
        return _token_cache.acquire_token_device_code(
            username, tenant_id, log=log, scope=scope
        )
    except Exception as e:
        if log:
            log(f"[X] Device code sign-in error: {e}")
        return None


def get_mysql_mfa_token(scope: str, user: str, log=None) -> Optional[str]:
    """Use the same work account for MySQL and optional ARM group discovery."""
    hint = user.strip() if "@" in user else ""
    with _broker_lock:
        browser = _mysql_browser_credentials.get(hint)
    if browser is None:
        token = get_aad_token_via_broker(scope, hint or None, None, log)
        if token:
            return token
    # Machines without Windows broker support can still use browser MFA without az.
    from azure.identity import InteractiveBrowserCredential

    with _broker_lock:
        browser = _mysql_browser_credentials.get(hint)
        if browser is None:
            browser = InteractiveBrowserCredential(
                client_id=AZURE_CLIENT_ID, login_hint=hint or None,
                timeout=_BROKER_INTERACTIVE_TIMEOUT_SECONDS,
            )
            _mysql_browser_credentials[hint] = browser
        try:
            return browser.get_token(scope).token
        except Exception:
            _mysql_browser_credentials.pop(hint, None)
            raise


def get_mysql_aad_access_token(
    auth: str,
    user: str = "",
    *,
    log: Optional[Callable[[str], None]] = None,
) -> str:
    """Obtain a Microsoft Entra access token for Azure Database for MySQL (token = password, SSL required)."""
    auth_l = (auth or "").strip().lower()
    if auth_l in ("sql", "windows"):
        raise ValueError("SQL or Windows auth does not use an Entra token.")
    log = log or (lambda _m: None)
    token: Optional[str] = None
    if auth_l == "azure_cli":
        token = get_token_via_azure_cli(MYSQL_DATABASE_SCOPE)
    elif auth_l == "entra_mfa":
        token = get_mysql_mfa_token(MYSQL_DATABASE_SCOPE, user or "", log)
    elif auth_l == "device_code":
        if not (user or "").strip() or "@" not in (user or ""):
            raise ValueError(
                "Device code sign-in requires your work email (UPN) in the User/Email field."
            )
        token = get_token_device_code(user.strip(), log=log, scope=MYSQL_DATABASE_SCOPE)
    else:
        raise ValueError(
            f"Unsupported auth '{auth}' for Azure MySQL. Use Microsoft Entra (MFA), "
            "Azure CLI, or device code."
        )
    if not token:
        raise RuntimeError(
            "Could not obtain a Microsoft Entra token for Azure Database for MySQL. "
            "Ensure you are an Entra admin/user on the server, then sign in with MFA, "
            "run 'az login', or use device code. SQL password auth uses 'SQL login' instead."
        )
    return token


def clear_token_cache():
    """Clear the cached token (force re-authentication on next call)."""
    global _token_cache
    with _broker_lock:
        _mysql_browser_credentials.clear()
        _broker_credentials.clear()
        _broker_token_cache.clear()
    with _cli_lock:
        _cli_token_cache.clear()
    if _token_cache:
        _token_cache.clear_cache()

