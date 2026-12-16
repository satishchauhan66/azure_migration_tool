# Author: Satish Chauhan
"""Tool-owned blob object for destination SQL → storage connectivity checks (no customer .bak)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Tuple

# Fixed path in the backup container — not under any database folder.
TOOL_BLOB_SQL_PROBE_REL_PATH = "_amt-tool/amt_blob_sql_read_probe.bak"

# Intentionally not a valid SQL backup; HEADERONLY errors prove SQL read blob bytes.
_TOOL_PROBE_PAYLOAD = b"AMT_BLOB_SQL_READ_PROBE_v1\n" + (b"\x00" * 400)

LogFn = Callable[[str], None]


def headeronly_error_means_blob_readable(err_text: str) -> bool:
    """
    True when SQL Server likely read the blob but rejected it as a backup (connectivity OK).
    False for auth, missing blob, or ADLS / unsupported storage errors.
    """
    u = (err_text or "").upper()
    if not u:
        return False
    auth_markers = (
        "OPERATING SYSTEM ERROR 5(",
        " ERROR 5 ",
        "AUTHENTICATIONFAILED",
        "AUTHORIZATION FAILURE",
        "403",
        "FORBIDDEN",
    )
    if any(m in u for m in auth_markers):
        return False
    if "CANNOT OPEN BACKUP DEVICE" in u:
        if "ERROR 50(" in u or "OPERATING SYSTEM ERROR 50" in u:
            return False
        if "ERROR 2(" in u or "NOT FOUND" in u or "DOES NOT EXIST" in u:
            return False
    invalid_backup_markers = (
        "NOT A VALID BACKUP",
        "NOT A VALID BACKUP SET",
        "3241",
        "MEDIA FAMILY",
        "3013",
        "BACKUP MEDIA KIT",
        "IS TERMINATING ABNORMALLY",
    )
    return any(m in u for m in invalid_backup_markers)


def ensure_tool_blob_sql_probe_uploaded(
    row: Dict[str, Any],
    log: LogFn,
) -> Tuple[bool, str]:
    """
    Ensure the shared tool probe object exists in the configured container.

    Uses the same auth as migrations from this workstation (connection string or Azure AD).
    Never reads or depends on customer backup paths.
    """
    container = (row.get("blob_container") or "").strip()
    if not container:
        return False, "Blob container not configured"

    mode = (row.get("blob_auth_mode") or "connection_string").strip().lower()
    if mode in ("mi", "managed_identity", "managed identity"):
        mode = "managed_identity"
    else:
        mode = "connection_string"

    try:
        from .local_backup_and_upload import _get_tool_blob_service_client
    except ImportError:
        from src.backup.local_backup_and_upload import _get_tool_blob_service_client

    try:
        client = _get_tool_blob_service_client(
            blob_auth_mode=mode,
            blob_connection_string=str(row.get("blob_connection_string") or ""),
            blob_account_url=str(row.get("blob_account_url") or ""),
            container=container,
            log=log,
            verbose_log=False,
        )
        bc = client.get_blob_client(container, TOOL_BLOB_SQL_PROBE_REL_PATH)
        try:
            props = bc.get_blob_properties()
            lm = getattr(props, "last_modified", None)
            log(
                f"Tool blob SQL probe already present at {TOOL_BLOB_SQL_PROBE_REL_PATH}"
                + (f" (last_modified={lm})" if lm else "")
            )
            return True, "Probe blob present"
        except Exception:
            pass
        log(f"Uploading tool-owned SQL connectivity probe to {TOOL_BLOB_SQL_PROBE_REL_PATH} …")
        bc.upload_blob(_TOOL_PROBE_PAYLOAD, overwrite=True)
        log("Tool probe upload complete (not a database backup).")
        return True, "Probe uploaded"
    except Exception as ex:
        msg = str(ex)[:400]
        log(f"Could not upload tool probe blob: {msg}")
        return False, msg