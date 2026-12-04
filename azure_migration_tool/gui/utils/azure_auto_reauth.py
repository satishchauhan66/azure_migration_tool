# Author: Satish Chauhan
"""Automatic Azure re-authentication for database list/connect (shared with backup tab behaviour)."""

from __future__ import annotations

import logging
from typing import Callable, Optional

logger = logging.getLogger(__name__)

_AUTH_ERROR_KEYWORDS = (
    "not authorized",
    "not authorised",
    "unauthorized",
    "unauthorised",
    "forbidden",
    "aadsts",
    "token",
    "login failed",
    "authentication",
    "expired",
    "consent",
    "sign in",
    "sign-in",
    "conditional access",
    "does not meet",
    "cannot access this",
)


def is_likely_auth_error(err: str) -> bool:
    low = (err or "").lower()
    if "query timeout expired" in low or "hyt00" in low:
        return False
    if "15530" in low or ("credential" in low and "already exists" in low):
        return False
    if "token expired" in low or "lifetime validation failed" in low:
        return True
    if "expired" in low and "query" not in low and "timeout" not in low:
        if any(x in low for x in ("token", "aadsts", "session", "certificate", "sas")):
            return True
    return any(k in low for k in _AUTH_ERROR_KEYWORDS if k != "expired")


def try_reauth_azure(
    auth: str,
    user: str,
    log: Optional[Callable[[str], None]] = None,
) -> bool:
    """Try to (re)authenticate without a button. Returns True if a retry may succeed."""

    def _log(msg: str) -> None:
        if log:
            log(msg)
        else:
            logger.info(msg)

    try:
        from azure_token_cache import (
            clear_token_cache,
            force_refresh_token,
            get_token_via_azure_cli,
            get_token_device_code,
        )
    except ImportError:
        try:
            from azure_migration_tool.azure_token_cache import (
                clear_token_cache,
                force_refresh_token,
                get_token_via_azure_cli,
                get_token_device_code,
            )
        except ImportError:
            clear_token_cache = None
            force_refresh_token = None
            get_token_via_azure_cli = None
            get_token_device_code = None
    try:
        from gui.widgets.azure_blob_browser import clear_azure_credential_cache
    except ImportError:
        try:
            from azure_migration_tool.gui.widgets.azure_blob_browser import (
                clear_azure_credential_cache,
            )
        except ImportError:
            clear_azure_credential_cache = None

    auth = (auth or "windows").strip().lower()
    user = (user or "").strip()

    try:
        _log("Attempting automatic re-authentication…")

        if auth == "azure_cli":
            if get_token_via_azure_cli and get_token_via_azure_cli():
                _log("[OK] Azure CLI session is valid; retrying.")
                return True
            try:
                try:
                    from src.utils.azcopy_utils import run_az_relogin
                except ImportError:
                    from azure_migration_tool.src.utils.azcopy_utils import run_az_relogin
                _log("Azure CLI session invalid — opening sign-in again…")
                if run_az_relogin(_log) and get_token_via_azure_cli and get_token_via_azure_cli():
                    _log("[OK] Azure CLI sign-in refreshed; retrying.")
                    return True
            except Exception as e:
                _log(f"(az relogin failed: {e})")
            try:
                from azure_token_cache import get_sql_token_via_broker
            except ImportError:
                from azure_migration_tool.azure_token_cache import get_sql_token_via_broker
            if get_sql_token_via_broker(username=user or None, log=_log):
                _log("[OK] Signed in via Windows broker; retrying.")
                return True
            return False

        if auth == "device_code":
            if clear_token_cache:
                try:
                    clear_token_cache()
                except Exception:
                    pass
            if not get_token_device_code:
                return False
            if get_token_device_code(user, log=_log):
                return True
            return False

        if auth != "entra_mfa":
            return True

        if not user:
            return False

        if force_refresh_token:
            try:
                tok = force_refresh_token(user)
                if tok:
                    _log("[OK] Refreshed SQL sign-in silently.")
                    return True
            except Exception as e:
                _log(f"(warn) Silent refresh failed: {e}")

        if get_token_via_azure_cli and get_token_via_azure_cli():
            _log("[OK] Using Azure CLI session as fallback.")
            return True

        # Do not clear_token_cache here — that forces a new MFA prompt and breaks reuse.
        _log("Silent refresh did not help; next connect may use driver sign-in (SSMS-style).")
        return True
    except Exception as e:
        _log(f"[X] Re-authentication error: {e}")
        return False