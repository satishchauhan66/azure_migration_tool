# Author: Satish Chauhan
"""Tool-owned blob object for destination SQL → storage connectivity checks (no customer .bak)."""

from __future__ import annotations

import re
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator
from uuid import uuid4

from ..utils.redact_secrets import redact_sensitive_text

# A full block avoids short reads on the first request. It contains no SQL data.
_TOOL_PROBE_PAYLOAD = b"AMT_BLOB_SQL_READ_PROBE_v2\n".ljust(65536, b"\0")

LogFn = Callable[[str], None]


def headeronly_error_means_blob_readable(err_text: str) -> bool:
    """Only for a fresh synthetic probe. SQL 3013 is a generic failure, not read evidence."""
    u = (err_text or "").upper()
    if re.search(
        r"CANNOT OPEN|OPERATING SYSTEM ERROR|ACCESS (IS )?DENIED|AUTHENTICATION|"
        r"AUTHORIZATION|FORBIDDEN|NOT FOUND|DOES NOT EXIST|TIMEOUT|TIMED OUT|"
        r"NETWORK|CONNECTION|TRANSPORT|I/O ERROR|HYT0[01]|\b(?:401|403|404|3201|3203)\b",
        u,
    ):
        return False
    codes = set(re.findall(r"(?:\(|\b(?:MSG|ERROR)[: ]+)(\d{3,6})\b", u))
    return "3241" in codes and codes <= {"3241", "3013"} and "INCORRECTLY FORMED" in u


@contextmanager
def uploaded_sql_probe(
    row: Dict[str, Any],
    log: LogFn,
) -> Iterator[str]:
    """Prove upload permission on every run; never list or replace existing blobs."""
    container = (row.get("blob_container") or "").strip()
    if not container:
        raise ValueError("Blob container not configured")

    try:
        from .local_backup_and_upload import _get_tool_blob_service_client
    except ImportError:
        from src.backup.local_backup_and_upload import _get_tool_blob_service_client

    client = _get_tool_blob_service_client(
        blob_auth_mode=row["blob_auth_mode"],
        blob_connection_string=row["blob_connection_string"],
        blob_account_url=row["blob_account_url"],
        container=container,
        log=log,
        verbose_log=False,
    )
    path = f"_amt-tool/sql-read-{uuid4().hex}.bak"
    bc = client.get_blob_client(container, path)
    log(f"Uploading temporary connectivity probe: {container}/{path}")
    upload = bc.upload_blob(_TOOL_PROBE_PAYLOAD, overwrite=False)
    try:
        yield path
    finally:
        try:
            from azure.core import MatchConditions

            bc.delete_blob(etag=upload["etag"], match_condition=MatchConditions.IfNotModified)
        except Exception as ex:
            log(f"[WARN] Could not remove temporary probe {path}: {redact_sensitive_text(str(ex))[:200]}")