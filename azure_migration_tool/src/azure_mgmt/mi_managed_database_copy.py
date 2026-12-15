# -*- coding: utf-8 -*-
"""
Online copy of an Azure SQL Managed Instance user database (startMove Copy + completeMove).

Azure requires the destination database name on the target MI to match the source database
name for startMove. Rename to the application target name after completeMove (SQL or cutover).
"""

from __future__ import annotations

import re
import time
from datetime import datetime
from typing import Any, Callable, List, Optional, Tuple
from urllib.parse import quote

import requests

try:
    from src.azure_mgmt.mi_pitr_restore import (
        StartRestoreResult,
        _format_http_error,
        _headers,
        get_access_token,
        get_managed_database_status,
        delete_managed_database,
        managed_database_exists,
        managed_database_id,
        poll_async_operation,
    )
except ImportError:
    from azure_migration_tool.src.azure_mgmt.mi_pitr_restore import (
        StartRestoreResult,
        _format_http_error,
        _headers,
        get_access_token,
        get_managed_database_status,
        delete_managed_database,
        managed_database_exists,
        managed_database_id,
        poll_async_operation,
    )

API_VERSION = "2023-08-01"
BASE = "https://management.azure.com"
_ARM_THROTTLE_RE = re.compile(r"try again after\s+'?(\d+)'?", re.IGNORECASE)
_MAX_ARM_THROTTLE_ATTEMPTS = 20


def _throttle_wait_seconds(response: requests.Response) -> float:
    """Honor Azure Retry-After or parse seconds from SubscriptionRequestsThrottled message."""
    raw = (response.headers.get("Retry-After") or "").strip()
    if raw:
        try:
            return max(1.0, float(raw)) + 1.0
        except ValueError:
            pass
    try:
        err = (response.json() or {}).get("error") or {}
        msg = str(err.get("message") or "")
    except Exception:
        msg = response.text or ""
    m = _ARM_THROTTLE_RE.search(msg)
    if m:
        return max(1.0, float(m.group(1))) + 1.0
    return 12.0


def _arm_request_with_retry(
    credential: Any,
    method: str,
    url: str,
    *,
    action: str,
    json_body: Optional[dict] = None,
    log: Optional[Callable[[str], None]] = None,
) -> requests.Response:
    log = log or (lambda _m: None)
    last: Optional[requests.Response] = None
    for attempt in range(1, _MAX_ARM_THROTTLE_ATTEMPTS + 1):
        token = get_access_token(credential)
        r = requests.request(
            method,
            url,
            headers=_headers(token),
            json=json_body,
            timeout=300,
        )
        last = r
        if r.status_code in (200, 201, 202, 204):
            return r
        if r.status_code in (429, 503) and attempt < _MAX_ARM_THROTTLE_ATTEMPTS:
            wait_s = _throttle_wait_seconds(r)
            log(
                f"ARM rate limit on {action} (HTTP {r.status_code}) — "
                f"not a disk/storage issue; retrying in {wait_s:.0f}s "
                f"({attempt}/{_MAX_ARM_THROTTLE_ATTEMPTS})…"
            )
            time.sleep(wait_s)
            continue
        return r
    assert last is not None
    return last


def start_managed_database_copy(
    credential: Any,
    *,
    source_subscription_id: str,
    source_resource_group: str,
    source_managed_instance: str,
    source_database: str,
    destination_database_arm_id: str,
    log: Optional[Callable[[str], None]] = None,
) -> StartRestoreResult:
    """POST startMove with operationMode Copy on the source database."""
    try:
        url = (
            f"{BASE}/subscriptions/{source_subscription_id}/resourceGroups/{source_resource_group}"
            f"/providers/Microsoft.Sql/managedInstances/{source_managed_instance}"
            f"/databases/{source_database}/startMove?api-version={API_VERSION}"
        )
        payload = {
            "destinationManagedDatabaseId": destination_database_arm_id.strip(),
            "operationMode": "Copy",
        }
        r = _arm_request_with_retry(
            credential,
            "POST",
            url,
            action="startMove (Copy)",
            json_body=payload,
            log=log,
        )
        if r.status_code not in (200, 202):
            err = _format_http_error("Start managed database copy", r)
            if r.status_code == 429:
                err += (
                    " This is Azure Resource Manager request throttling for this subscription, "
                    "not managed-instance disk space."
                )
            return StartRestoreResult(
                ok=False,
                http_status=r.status_code,
                error=err,
            )
        async_url = r.headers.get("Azure-AsyncOperation") or r.headers.get("Operation-Location")
        if async_url:
            return StartRestoreResult(
                ok=True,
                async_operation_url=async_url.strip(),
                http_status=r.status_code,
            )
        return StartRestoreResult(ok=True, http_status=r.status_code)
    except Exception as ex:
        return StartRestoreResult(ok=False, error=str(ex))


def complete_managed_database_copy(
    credential: Any,
    *,
    source_subscription_id: str,
    source_resource_group: str,
    source_managed_instance: str,
    source_database: str,
    destination_database_arm_id: str,
    log: Optional[Callable[[str], None]] = None,
) -> StartRestoreResult:
    """POST completeMove after copy seeding reaches ready-for-completion."""
    try:
        url = (
            f"{BASE}/subscriptions/{source_subscription_id}/resourceGroups/{source_resource_group}"
            f"/providers/Microsoft.Sql/managedInstances/{source_managed_instance}"
            f"/databases/{source_database}/completeMove?api-version={API_VERSION}"
        )
        payload = {"destinationManagedDatabaseId": destination_database_arm_id.strip()}
        r = _arm_request_with_retry(
            credential,
            "POST",
            url,
            action="completeMove",
            json_body=payload,
            log=log,
        )
        if r.status_code not in (200, 202):
            err = _format_http_error("Complete managed database copy", r)
            if r.status_code == 429:
                err += " (ARM rate limit — retrying may succeed; not MI disk space.)"
            return StartRestoreResult(
                ok=False,
                http_status=r.status_code,
                error=err,
            )
        async_url = r.headers.get("Azure-AsyncOperation") or r.headers.get("Operation-Location")
        if async_url:
            return StartRestoreResult(
                ok=True,
                async_operation_url=async_url.strip(),
                http_status=r.status_code,
            )
        return StartRestoreResult(ok=True, http_status=r.status_code)
    except Exception as ex:
        return StartRestoreResult(ok=False, error=str(ex))


def _list_copy_operations(
    credential: Any,
    *,
    subscription_id: str,
    resource_group: str,
    location: str,
    source_managed_instance: str,
    source_database: str = "",
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[List[dict], Optional[str]]:
    filt = (
        "Properties/OperationMode eq 'Copy' and "
        f"Properties/SourceManagedInstanceName eq '{source_managed_instance}'"
    )
    url = (
        f"{BASE}/subscriptions/{subscription_id}/resourceGroups/{resource_group}"
        f"/providers/Microsoft.Sql/locations/{location}/managedDatabaseMoveOperationResults"
        f"?api-version={API_VERSION}&onlyLatestPerDatabase=true&$filter={quote(filt, safe='')}"
    )
    r = _arm_request_with_retry(
        credential,
        "GET",
        url,
        action="list copy operations",
        log=log,
    )
    if r.status_code != 200:
        return [], _format_http_error("List managed database copy operations", r)
    rows = (r.json() or {}).get("value") or []
    return rows if isinstance(rows, list) else [], None


def _copy_destination_arm_id(row: dict) -> str:
    props = row.get("properties") or {}
    for key in (
        "targetManagedDatabaseId",
        "destinationManagedDatabaseId",
        "targetDatabaseId",
    ):
        val = (props.get(key) or "").strip()
        if val:
            return val
    return ""


def _operation_start_epoch(row: dict) -> float:
    raw = str((row.get("properties") or {}).get("startTime") or "").strip()
    if not raw:
        return 0.0
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        return datetime.fromisoformat(raw).timestamp()
    except ValueError:
        return 0.0


def _find_copy_operation(
    rows: List[dict],
    *,
    source_database: str,
    destination_database_arm_id: str,
    not_before_epoch: Optional[float] = None,
) -> Optional[dict]:
    dest_arm = destination_database_arm_id.strip().lower()
    dest_name = dest_arm.rstrip("/").split("/")[-1] if dest_arm else ""
    src_want = (source_database or "").strip().lower()
    matches: List[dict] = []
    for row in rows:
        props = row.get("properties") or {}
        src_name = (
            props.get("sourceDatabaseName")
            or props.get("sourceManagedDatabaseName")
            or row.get("name")
            or ""
        )
        if isinstance(src_name, str) and "/" in src_name:
            src_name = src_name.rsplit("/", 1)[-1]
        if src_want and str(src_name).strip().lower() not in ("", src_want):
            continue
        tid = _copy_destination_arm_id(row).lower()
        tname = str(props.get("targetDatabaseName") or "").strip().lower()
        if tid and tid == dest_arm:
            matches.append(row)
            continue
        if dest_name and tname == dest_name:
            matches.append(row)
    if not_before_epoch is not None:
        slack = 60.0
        filtered = [
            r for r in matches if _operation_start_epoch(r) >= not_before_epoch - slack
        ]
        if filtered:
            matches = filtered
        elif matches:
            return None
    if not matches:
        return None
    return max(matches, key=_operation_start_epoch)


def _complete_move_error_is_benign(error: Optional[str]) -> bool:
    msg = (error or "").lower()
    return any(
        x in msg
        for x in (
            "already complete",
            "already completed",
            "not in a state",
            "no move operation",
        )
    )


def _operation_kind(row: dict) -> str:
    props = row.get("properties") or {}
    return str(
        props.get("operation")
        or props.get("operationFriendlyName")
        or ""
    ).lower()


def _is_start_copy_or_move_operation(row: dict) -> bool:
    kind = _operation_kind(row)
    if not kind:
        return True
    if any(x in kind for x in ("continue", "completemanaged", "complete azure")):
        return False
    return "start" in kind


def _is_complete_move_operation(row: dict) -> bool:
    kind = _operation_kind(row)
    return any(
        x in kind
        for x in (
            "continuemanaged",
            "completemanaged",
            "complete azure sql managed instance database move",
        )
    )


def _copy_move_fully_completed(rows: List[dict], *, source_database: str, dest_arm: str) -> bool:
    for row in rows:
        if not _find_copy_operation(
            rows=[row],
            source_database=source_database,
            destination_database_arm_id=dest_arm,
        ):
            continue
        state = _operation_blob_state(row).lower()
        if _is_complete_move_operation(row) and state in ("succeeded", "completed"):
            return True
    return False


def _operation_is_ready_to_complete(state: str, row: Optional[dict] = None) -> bool:
    s = (state or "").lower()
    if any(x in s for x in ("ready", "pendingcomplete", "pending completion")):
        return True
    props = (row or {}).get("properties") or {}
    for key in (
        "managedDatabaseMoveOperationStatus",
        "operationStatus",
        "status",
    ):
        val = str(props.get(key) or "").lower()
        if any(x in val for x in ("ready", "pendingcomplete", "pending completion")):
            return True
    # ARM list API: after seeding, Start* operation properties.state is "Succeeded"
    # (portal: "Copy ready for completion") — not the same as startMove async Done.
    if row and _is_start_copy_or_move_operation(row) and s in ("succeeded", "completed"):
        return True
    return False


def _operation_is_fully_done_on_target(row: dict) -> bool:
    """True only after Continue/completeMove ARM operation — not 'ready for completion' labels."""
    state = _operation_blob_state(row).lower()
    if state not in ("succeeded", "completed"):
        return False
    return _is_complete_move_operation(row)


def _destination_database_on_target(
    credential: Any,
    *,
    destination_subscription_id: str,
    destination_resource_group: str,
    destination_managed_instance: str,
    destination_database: str,
) -> Tuple[Optional[bool], Optional[str]]:
    return managed_database_exists(
        credential,
        subscription_id=destination_subscription_id,
        resource_group=destination_resource_group,
        managed_instance=destination_managed_instance,
        database_name=destination_database,
    )


def _copy_finished_on_target(
    credential: Any,
    row: dict,
    *,
    destination_subscription_id: str,
    destination_resource_group: str,
    destination_managed_instance: str,
    destination_database: str,
) -> bool:
    if not _operation_is_fully_done_on_target(row):
        return False
    exists, _ = _destination_database_on_target(
        credential,
        destination_subscription_id=destination_subscription_id,
        destination_resource_group=destination_resource_group,
        destination_managed_instance=destination_managed_instance,
        destination_database=destination_database,
    )
    return exists is True


def _operation_is_failed(state: str) -> bool:
    s = (state or "").lower()
    return any(x in s for x in ("failed", "canceled", "cancelled", "error"))


def _operation_blob_state(row: dict) -> str:
    props = row.get("properties") or {}
    for key in (
        "operationStatus",
        "managedDatabaseMoveOperationStatus",
        "status",
        "state",
    ):
        val = props.get(key)
        if val:
            return str(val)
    return str(row.get("status") or "")


def wait_for_copy_ready_for_completion(
    credential: Any,
    *,
    source_subscription_id: str,
    source_resource_group: str,
    source_location: str,
    source_managed_instance: str,
    source_database: str,
    destination_database_arm_id: str,
    poll_interval_sec: float = 30.0,
    timeout_sec: float = 7200.0,
    not_before_epoch: Optional[float] = None,
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, str]:
    """Poll until Azure reports the copy is ready to complete (or failed)."""
    log = log or (lambda _m: None)
    started = time.monotonic()
    deadline = started + timeout_sec
    while time.monotonic() < deadline:
        rows, err = _list_copy_operations(
            credential,
            subscription_id=source_subscription_id,
            resource_group=source_resource_group,
            location=source_location,
            source_managed_instance=source_managed_instance,
            source_database=source_database,
            log=log,
        )
        if err:
            log(f"(copy status list: {err})")
        elif rows:
            match = _find_copy_operation(
                rows,
                source_database=source_database,
                destination_database_arm_id=destination_database_arm_id,
                not_before_epoch=not_before_epoch,
            )
            if not match:
                if not_before_epoch is not None:
                    log("Copy operation status: waiting for new copy in ARM (ignoring older history)…")
                else:
                    log("Copy operation status: no matching destination yet…")
                time.sleep(max(5.0, poll_interval_sec))
                continue
            state = _operation_blob_state(match).lower()
            log(f"Copy operation status: {state or 'unknown'}")
            if _operation_is_fully_done_on_target(match):
                return True, "CompleteMoveArmSucceeded"
            if _operation_is_ready_to_complete(state, match):
                return True, state or "Ready"
            if _operation_is_failed(state):
                return False, state or "Failed"
            if any(x in state for x in ("inprogress", "in progress", "seeding", "pending")):
                log(f"Copy seeding in progress (ARM: {state})…")
        else:
            log("Copy operation status: waiting for ARM list entry…")
        time.sleep(max(5.0, poll_interval_sec))
    return False, f"Timed out waiting for copy to become ready ({int(timeout_sec // 60)} min)."


def _drop_destination_for_fresh_copy(
    credential: Any,
    *,
    destination_subscription_id: str,
    destination_resource_group: str,
    destination_managed_instance: str,
    destination_database: str,
    poll_interval_sec: float,
    timeout_sec: float,
    log: Callable[[str], None],
) -> Tuple[bool, str]:
    exists, err = managed_database_exists(
        credential,
        subscription_id=destination_subscription_id,
        resource_group=destination_resource_group,
        managed_instance=destination_managed_instance,
        database_name=destination_database,
    )
    if err:
        log(f"(could not check target database: {err})")
    if exists is not True:
        return True, ""
    log(
        f"Removing existing target database '{destination_database}' so the new copy is clean "
        "and uses the latest source data…"
    )
    dres = delete_managed_database(
        credential,
        subscription_id=destination_subscription_id,
        resource_group=destination_resource_group,
        managed_instance=destination_managed_instance,
        database_name=destination_database,
    )
    if not dres.ok:
        return False, dres.error or f"Could not drop '{destination_database}' for fresh copy."
    if dres.async_operation_url:
        ok, msg, _ = poll_async_operation(
            credential,
            dres.async_operation_url,
            poll_interval_sec=max(5.0, poll_interval_sec),
            timeout_sec=max(120.0, timeout_sec),
            log=log,
        )
        if not ok:
            return False, msg or f"Drop of '{destination_database}' did not finish."
    log(f"[OK] Target copy slot '{destination_database}' cleared.")
    time.sleep(2.0)
    return True, ""


def run_managed_database_copy(
    credential: Any,
    *,
    source_subscription_id: str,
    source_resource_group: str,
    source_managed_instance: str,
    source_database: str,
    source_location: str,
    destination_subscription_id: str,
    destination_resource_group: str,
    destination_managed_instance: str,
    destination_database: str,
    poll_interval_sec: float = 30.0,
    timeout_sec: float = 7200.0,
    fresh_start: bool = True,
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, str]:
    """
    Start copy, wait until ready, complete, and poll async ARM steps.

    When ``fresh_start`` is True (default), drops any same-name target copy database and
    always runs a new startMove — prior ARM move/copy history is not resumed.

    Returns (success, message).
    """
    log = log or (lambda _m: None)
    dest_arm = managed_database_id(
        destination_subscription_id,
        destination_resource_group,
        destination_managed_instance,
        destination_database,
    )

    dest_params = dict(
        destination_subscription_id=destination_subscription_id,
        destination_resource_group=destination_resource_group,
        destination_managed_instance=destination_managed_instance,
        destination_database=destination_database,
    )

    skip_start = False
    existing: Optional[dict] = None
    rows: List[dict] = []

    if fresh_start:
        log("Fresh copy: latest data from source (not resuming old ARM copy operations).")
        ok_drop, drop_msg = _drop_destination_for_fresh_copy(
            credential,
            destination_subscription_id=destination_subscription_id,
            destination_resource_group=destination_resource_group,
            destination_managed_instance=destination_managed_instance,
            destination_database=destination_database,
            poll_interval_sec=poll_interval_sec,
            timeout_sec=timeout_sec,
            log=log,
        )
        if not ok_drop:
            return False, drop_msg
    else:
        list_err: Optional[str] = None
        rows, list_err = _list_copy_operations(
            credential,
            subscription_id=source_subscription_id,
            resource_group=source_resource_group,
            location=source_location,
            source_managed_instance=source_managed_instance,
            source_database=source_database,
            log=log,
        )
        if list_err:
            log(f"(could not list copy operations: {list_err})")

        existing = (
            _find_copy_operation(
                rows,
                source_database=source_database,
                destination_database_arm_id=dest_arm,
            )
            if rows
            else None
        )
        dest_status, st_err = get_managed_database_status(
            credential,
            subscription_id=destination_subscription_id,
            resource_group=destination_resource_group,
            managed_instance=destination_managed_instance,
            database_name=destination_database,
        )
        if st_err:
            log(f"(destination status: {st_err})")
        elif dest_status:
            log(f"Destination database status (before resume): {dest_status}")

    if not fresh_start and rows and _copy_move_fully_completed(
        rows,
        source_database=source_database,
        dest_arm=dest_arm,
    ):
        if _destination_database_on_target(credential, **dest_params)[0] is True:
            log("Copy operation already finalized (completeMove succeeded in ARM).")
            dest_status_done, _ = get_managed_database_status(
                credential,
                subscription_id=destination_subscription_id,
                resource_group=destination_resource_group,
                managed_instance=destination_managed_instance,
                database_name=destination_database,
            )
            if dest_status_done:
                log(f"Destination database status: {dest_status_done}")
            return True, "Copy already completed."
        log(
            "[WARN] ARM lists a finished completeMove but the destination database is missing "
            f"on '{destination_managed_instance}' — will run completeMove / startMove as needed."
        )

    if not fresh_start and existing:
        op_state = _operation_blob_state(existing)
        log(f"Existing copy operation: {op_state or 'unknown'}")
        if _copy_finished_on_target(credential, existing, **dest_params):
            log("Latest ARM row shows completeMove finished and database is on the target.")
            return True, "Copy already completed."
        if _operation_is_fully_done_on_target(existing):
            log(
                "[WARN] ARM completeMove succeeded historically but database is missing — "
                "starting a fresh copy path."
            )
            existing = None
        elif _operation_is_failed(op_state):
            log("Previous copy failed or was canceled — starting a new copy…")
        else:
            dest_present, dest_pres_err = _destination_database_on_target(credential, **dest_params)
            if dest_pres_err:
                log(f"(destination presence check: {dest_pres_err})")
            if dest_present is False and _operation_is_ready_to_complete(op_state, existing):
                log(
                    "[WARN] Copy shows ready in ARM but destination database is missing "
                    "(timed out/canceled copy?) — starting a new copy."
                )
            else:
                skip_start = True
            if skip_start and _operation_is_ready_to_complete(op_state, existing):
                log(
                    "Copy seeding finished (ARM Succeeded) — running completeMove next "
                    "(required before the database is fully usable)."
                )
            elif skip_start:
                log(
                    "Resuming copy — will wait if needed, then run completeMove "
                    "(required before the database is fully usable)."
                )

    copy_epoch_marker: Optional[float] = time.time() if fresh_start else None

    if not skip_start:
        time.sleep(2.0)
        if copy_epoch_marker is None:
            copy_epoch_marker = time.time()
        log("Starting managed database copy (startMove, mode=Copy)…")
        start = start_managed_database_copy(
            credential,
            source_subscription_id=source_subscription_id,
            source_resource_group=source_resource_group,
            source_managed_instance=source_managed_instance,
            source_database=source_database,
            destination_database_arm_id=dest_arm,
            log=log,
        )
        if not start.ok:
            if fresh_start:
                return False, start.error or "Start copy failed."
            # Another run may have started the copy despite HTTP error — try resume once.
            rows2, _ = _list_copy_operations(
                credential,
                subscription_id=source_subscription_id,
                resource_group=source_resource_group,
                location=source_location,
                source_managed_instance=source_managed_instance,
                source_database=source_database,
                log=log,
            )
            if _find_copy_operation(
                rows2,
                source_database=source_database,
                destination_database_arm_id=dest_arm,
            ):
                log("startMove failed but a matching copy exists — resuming…")
                skip_start = True
            else:
                return False, start.error or "Start copy failed."
        elif start.async_operation_url:
            ok, msg, _ = poll_async_operation(
                credential,
                start.async_operation_url,
                poll_interval_sec=poll_interval_sec,
                timeout_sec=timeout_sec,
                log=log,
            )
            if not ok:
                return False, msg or "Start copy async failed."

    rows_resume, _ = _list_copy_operations(
        credential,
        subscription_id=source_subscription_id,
        resource_group=source_resource_group,
        location=source_location,
        source_managed_instance=source_managed_instance,
        source_database=source_database,
        log=log,
    )
    epoch_filter = copy_epoch_marker if fresh_start else None
    match_now = (
        _find_copy_operation(
            rows_resume,
            source_database=source_database,
            destination_database_arm_id=dest_arm,
            not_before_epoch=epoch_filter,
        )
        if rows_resume
        else existing
    )
    if (
        not fresh_start
        and match_now
        and _copy_finished_on_target(credential, match_now, **dest_params)
    ):
        return True, "Copy already completed."
    if match_now and _operation_is_ready_to_complete(_operation_blob_state(match_now), match_now):
        log("Copy seeding finished (ARM Succeeded) — proceeding to completeMove.")
        ready, state = True, _operation_blob_state(match_now)
    else:
        log("Waiting for copy seeding (ready for completion)…")
        ready, state = wait_for_copy_ready_for_completion(
            credential,
            source_subscription_id=source_subscription_id,
            source_resource_group=source_resource_group,
            source_location=source_location,
            source_managed_instance=source_managed_instance,
            source_database=source_database,
            destination_database_arm_id=dest_arm,
            poll_interval_sec=poll_interval_sec,
            timeout_sec=timeout_sec,
            not_before_epoch=epoch_filter,
            log=log,
        )

    if state == "CompleteMoveArmSucceeded":
        if match_now and _copy_finished_on_target(credential, match_now, **dest_params):
            return True, "Copy already completed."
        log(
            "[WARN] ARM shows completeMove succeeded but destination database is missing — "
            "attempting completeMove / recovery."
        )

    if not ready:
        if skip_start or existing:
            log(
                f"[WARN] Copy wait ended ({state}) — attempting completeMove anyway "
                "(recovery for stuck in-flight copy)."
            )
        else:
            return False, state

    log("Completing managed database copy (completeMove)…")
    done = complete_managed_database_copy(
        credential,
        source_subscription_id=source_subscription_id,
        source_resource_group=source_resource_group,
        source_managed_instance=source_managed_instance,
        source_database=source_database,
        destination_database_arm_id=dest_arm,
        log=log,
    )
    if not done.ok:
        if _complete_move_error_is_benign(done.error):
            log(f"completeMove: {done.error} (treating as already finished)")
        else:
            return False, done.error or "Complete copy failed."
    elif done.async_operation_url:
        ok, msg, _ = poll_async_operation(
            credential,
            done.async_operation_url,
            poll_interval_sec=poll_interval_sec,
            timeout_sec=timeout_sec,
            log=log,
        )
        if not ok:
            if _complete_move_error_is_benign(msg):
                log(f"completeMove async: {msg} (treating as already finished)")
            else:
                return False, msg or "Complete copy async failed."
        else:
            return True, msg or "Copy completed."

    dest_status2, _ = get_managed_database_status(
        credential,
        subscription_id=destination_subscription_id,
        resource_group=destination_resource_group,
        managed_instance=destination_managed_instance,
        database_name=destination_database,
    )
    if dest_status2:
        log(f"Destination database status (after completeMove): {dest_status2}")
    return True, "Copy completed."