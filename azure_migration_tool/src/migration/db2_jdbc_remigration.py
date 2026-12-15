# Author: Satish Chauhan
"""Re-migrate one DB2 table into SQL Server / Azure SQL via JDBC read + INSERT (no BCP)."""

from __future__ import annotations

import logging
import threading
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from ..utils.database import pick_sql_driver
from ..utils.paths import qident
from .bcp_migration import TableResult, _log
from .data_migration import (
    build_insert_statement,
    count_rows,
    disable_foreign_keys_for_table,
    disable_nonclustered_indexes_for_table,
    disable_triggers_for_table,
    enable_foreign_keys_list,
    enable_triggers_for_table,
    rebuild_indexes_for_table,
    set_identity_insert,
    truncate_table,
)
from .db2_bcp_migration import (
    DEFAULT_JDBC_FETCH,
    _fetch_db2_columns,
    _prepare_db2_jdbc_conn,
    _safe_close_db2,
    _split_fqn,
    connect_db2,
)

LogFn = Callable[[str], None]
Db2RemigrationProgressFn = Callable[[str, float, int, int, str], None]


def _connect_dest_sql(dest_role: Dict[str, Any], logger: logging.Logger):
    """SQL Server / Azure SQL using the same MSAL-aware path as the GUI."""
    try:
        from gui.utils.database_utils import connect_with_msal_cache
    except ImportError:
        from azure_migration_tool.gui.utils.database_utils import connect_with_msal_cache

    return connect_with_msal_cache(
        server=(dest_role.get("server") or "").strip(),
        database=(dest_role.get("db") or "").strip(),
        auth=(dest_role.get("auth") or "windows").strip(),
        user=dest_role.get("user") or "",
        password=dest_role.get("password") or None,
        driver=pick_sql_driver(logger),
        timeout=60,
    )


def _resolve_db2_schema_table(schema: str, table: str) -> Tuple[str, str]:
    """DB2 system catalog matching (unquoted identifiers are stored uppercase)."""
    sch = (schema or "").strip()
    tbl = (table or "").strip()
    if not sch or not tbl:
        raise ValueError("DB2 schema and table name are required.")
    return sch.upper(), tbl.upper()


def _sql_param(val: Any) -> Any:
    if val is None:
        return None
    tname = type(val).__name__
    if "java" in str(type(val)).lower() or tname in ("JavaObject",):
        s = str(val).strip()
        if not s or s.lower() == "null":
            return None
        try:
            if "." in s:
                return Decimal(s)
        except Exception:
            pass
        return s
    if isinstance(val, Decimal):
        return val
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    return val


def _list_dest_columns_on_conn(dest_cur, schema: str, table: str) -> List[Dict[str, Any]]:
    dest_cur.execute(
        """
        SELECT c.name, ty.name, c.max_length, c.is_nullable, c.is_identity, c.column_id
        FROM sys.columns c
        JOIN sys.types ty ON ty.user_type_id = c.user_type_id
        JOIN sys.tables t ON t.object_id = c.object_id
        JOIN sys.schemas s ON s.schema_id = t.schema_id
        WHERE s.name = ? AND t.name = ?
        ORDER BY c.column_id
        """,
        schema,
        table,
    )
    return [
        {
            "name": r[0],
            "type_name": r[1],
            "max_length": r[2],
            "is_nullable": bool(r[3]),
            "is_identity": bool(r[4]),
            "column_id": int(r[5]),
        }
        for r in dest_cur.fetchall()
    ]


def _matched_write_columns(
    db2_cols: Sequence[Dict[str, Any]],
    dest_cols: Sequence[Dict[str, Any]],
    dest_fqn: str,
) -> Tuple[List[str], List[str], bool]:
    if not dest_cols:
        raise RuntimeError(f"Destination table not found: {dest_fqn}")
    by_lower = {c["name"].lower(): c for c in dest_cols}
    dest_names: List[str] = []
    db2_names: List[str] = []
    has_identity = False
    for c in db2_cols:
        if (c.get("type_name") or "").upper() == "BLOB":
            continue
        hit = by_lower.get(c["name"].lower())
        if not hit:
            continue
        if hit.get("is_identity"):
            has_identity = True
        dest_names.append(hit["name"])
        db2_names.append(c["name"])
    if not dest_names:
        raise RuntimeError(f"No matching destination columns for {dest_fqn}")
    return dest_names, db2_names, has_identity


def _fetch_db2_batches(
    src_role: Dict[str, Any],
    db2_schema: str,
    db2_table: str,
    db2_select_names: Sequence[str],
    batch_size: int,
    *,
    fetch_size: int,
    cancel_event: Optional[threading.Event],
    log: Optional[LogFn],
    row_hint: int,
    logger: logging.Logger,
):
    col_list = ", ".join(f'"{c}"' for c in db2_select_names)
    sql = f'SELECT {col_list} FROM "{db2_schema}"."{db2_table}"'
    ncols = len(db2_select_names)

    conn = connect_db2(src_role, logger)
    _prepare_db2_jdbc_conn(conn)
    try:
        cur = conn.cursor()
        _log(log, f"DB2 JDBC read {db2_schema}.{db2_table} …")
        cur.execute(sql)
        try:
            jstmt = getattr(cur, "_statement", None) or getattr(cur, "statement", None)
            if jstmt is not None and hasattr(jstmt, "setFetchSize"):
                jstmt.setFetchSize(int(fetch_size))
        except Exception:
            pass

        use_fetchall = row_hint <= 0 or row_hint <= 500_000
        if use_fetchall:
            try:
                all_rows = cur.fetchall() or []
            except Exception as ex:
                msg = str(ex).lower()
                if "result set is closed" in msg or "-4470" in msg:
                    all_rows = []
                else:
                    raise
            batch: List[Tuple[Any, ...]] = []
            for row in all_rows:
                if cancel_event and cancel_event.is_set():
                    return
                batch.append(
                    tuple(_sql_param(row[i] if i < len(row) else None) for i in range(ncols))
                )
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch
        else:
            batch = []
            while True:
                if cancel_event and cancel_event.is_set():
                    return
                try:
                    row = cur.fetchone()
                except Exception as ex:
                    msg = str(ex).lower()
                    if "result set is closed" in msg or "-4470" in msg:
                        break
                    raise
                if row is None:
                    break
                batch.append(
                    tuple(_sql_param(row[i] if i < len(row) else None) for i in range(ncols))
                )
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch
        try:
            conn.commit()
        except Exception:
            pass
    finally:
        _safe_close_db2(conn)


def run_db2_table_remigration(
    cfg: Dict[str, Any],
    source_table: str,
    work_dir: Path,
    log: LogFn,
    *,
    dest_table: Optional[str] = None,
    row_hint: int = 0,
    cancel_event: Optional[threading.Event] = None,
    progress_callback: Optional[Db2RemigrationProgressFn] = None,
) -> TableResult:
    """Truncate destination (after disabling FKs/triggers), copy DB2 rows via JDBC INSERT."""
    src_tbl = (source_table or "").strip()
    if not src_tbl:
        raise ValueError("source_table is required.")
    dest_fqn = (dest_table or src_tbl).strip()
    d_schema, d_name = _split_fqn(dest_fqn)
    s_schema, _ = _split_fqn(src_tbl)

    def _progress(phase: str, pct: float, cur: int, goal: int, detail: str = "") -> None:
        if progress_callback:
            progress_callback(phase, pct, cur, goal, detail)

    lg = logging.getLogger("db2_jdbc_remigrate")
    src_role = {
        "server": cfg["src_server"],
        "db": cfg["src_db"],
        "user": cfg.get("src_user") or "",
        "password": cfg.get("src_password"),
        "port": int(cfg.get("src_port") or 50000),
        "schema": (cfg.get("src_schema") or s_schema or "").strip(),
    }
    dest_role = {
        "server": cfg["dest_server"],
        "db": cfg["dest_db"],
        "auth": cfg.get("dest_auth") or "windows",
        "user": cfg.get("dest_user") or "",
        "password": cfg.get("dest_password"),
    }

    batch_size = int(cfg.get("batch_size") or 5000)
    fetch_size = int(cfg.get("jdbc_fetch_size") or DEFAULT_JDBC_FETCH)

    _log(
        log,
        f"=== Re-migrate `{src_tbl}` (DB2) -> `{dest_fqn}` (SQL JDBC insert) "
        f"({src_role['server']} -> {dest_role['server']}) ===",
    )
    Path(work_dir).mkdir(parents=True, exist_ok=True)

    _, s_name = _split_fqn(src_tbl)
    db2_sch, db2_tbl = _resolve_db2_schema_table(s_schema, s_name)

    conn_db2 = connect_db2(src_role, lg)
    try:
        cur_db2 = conn_db2.cursor()
        db2_cols = _fetch_db2_columns(cur_db2, db2_sch, db2_tbl)
        if not db2_cols:
            db2_cols = _fetch_db2_columns(cur_db2, s_schema, s_name)
    finally:
        _safe_close_db2(conn_db2)
    if not db2_cols:
        raise RuntimeError(f"No columns on DB2 table {src_tbl}")

    disabled_fks: List[Tuple[str, str, str]] = []
    triggers_were_disabled = False
    indexes_disabled = False
    t0 = time.monotonic()
    inserted = 0
    has_identity = False
    dest_conn = _connect_dest_sql(dest_role, lg)
    dest_conn.autocommit = False
    dest_cur = dest_conn.cursor()

    dest_cols = _list_dest_columns_on_conn(dest_cur, d_schema, d_name)
    dest_insert_names, db2_select_names, has_identity = _matched_write_columns(
        db2_cols, dest_cols, dest_fqn
    )
    insert_sql = build_insert_statement(d_schema, d_name, list(dest_insert_names))

    try:
        _progress("backup", 5, 0, 1, "Disabling constraints on destination…")
        _log(log, f"Disabling FKs touching `{dest_fqn}` …")
        disabled_fks = disable_foreign_keys_for_table(dest_cur, d_schema, d_name, lg)
        dest_conn.commit()
        triggers_were_disabled = disable_triggers_for_table(dest_cur, d_schema, d_name, lg)
        dest_conn.commit()
        _log(log, f"Disabling non-clustered indexes on `{dest_fqn}` …")
        disable_nonclustered_indexes_for_table(dest_cur, d_schema, d_name, lg)
        indexes_disabled = True
        dest_conn.commit()

        _log(log, f"Truncating `{dest_fqn}` …")
        truncate_table(dest_cur, d_schema, d_name, conn=dest_conn, logger=lg)
        dest_conn.commit()

        if has_identity:
            _log(log, f"IDENTITY_INSERT ON for `{dest_fqn}`")
            set_identity_insert(dest_cur, d_schema, d_name, True)
            dest_conn.commit()

        use_fast_executemany = True
        dest_cur.fast_executemany = use_fast_executemany
        batch_no = 0
        _progress("backup", 15, 0, 1, "Reading DB2 and inserting rows…")

        for rows in _fetch_db2_batches(
            src_role,
            db2_sch,
            db2_tbl,
            db2_select_names,
            batch_size,
            fetch_size=fetch_size,
            cancel_event=cancel_event,
            log=log,
            row_hint=int(row_hint or 0),
            logger=lg,
        ):
            if cancel_event and cancel_event.is_set():
                raise RuntimeError("Re-migrate cancelled.")
            batch_no += 1
            try:
                dest_cur.executemany(insert_sql, rows)
            except Exception as batch_err:
                if use_fast_executemany:
                    _log(log, f"Batch insert retry without fast_executemany: {batch_err}")
                    use_fast_executemany = False
                    dest_cur.fast_executemany = False
                    dest_cur.executemany(insert_sql, rows)
                else:
                    raise
            dest_conn.commit()
            inserted += len(rows)
            if batch_no % 10 == 0:
                _log(log, f"  … inserted {inserted:,} rows")
                pct = min(90.0, 15.0 + (inserted / max(1, row_hint)) * 75.0 if row_hint else 40.0)
                _progress("restore", pct, inserted, max(inserted, row_hint or inserted), "Inserting…")

        if has_identity:
            set_identity_insert(dest_cur, d_schema, d_name, False)
            dest_conn.commit()

        _progress("restore", 95, inserted, max(1, inserted), "Re-enabling constraints…")
        if indexes_disabled:
            rebuild_indexes_for_table(dest_cur, d_schema, d_name, lg)
            dest_conn.commit()
        if triggers_were_disabled:
            enable_triggers_for_table(dest_cur, d_schema, d_name, lg)
            dest_conn.commit()
        if disabled_fks:
            enable_foreign_keys_list(dest_cur, disabled_fks, lg)
            dest_conn.commit()

        dest_n = count_rows(dest_cur, d_schema, d_name)
        ok = dest_n == inserted
        msg = f"jdbc-insert: {inserted:,} rows"
        if not ok:
            msg = f"jdbc-insert: inserted={inserted:,} dest_count={dest_n:,}"
        _log(log, f"After re-migrate — `{src_tbl}` vs `{dest_fqn}`: {msg}")
        _progress("done", 100, inserted, max(1, inserted), f"Table `{src_tbl}` re-migrated.")
        _log(log, f"Re-migrate complete for `{src_tbl}`.")
        tr = TableResult(
            table=src_tbl,
            status="ok" if ok else "fail",
            src_rows=inserted,
            dest_rows=dest_n,
            duration_sec=time.monotonic() - t0,
            message=msg,
            error=None if ok else msg,
        )
        if not ok:
            raise RuntimeError(msg)
        return tr
    except Exception:
        try:
            dest_conn.rollback()
        except Exception:
            pass
        try:
            if has_identity:
                set_identity_insert(dest_cur, d_schema, d_name, False)
                dest_conn.commit()
        except Exception:
            pass
        try:
            if indexes_disabled:
                rebuild_indexes_for_table(dest_cur, d_schema, d_name, lg)
                dest_conn.commit()
        except Exception:
            pass
        try:
            if triggers_were_disabled:
                enable_triggers_for_table(dest_cur, d_schema, d_name, lg)
                dest_conn.commit()
        except Exception:
            pass
        try:
            if disabled_fks:
                enable_foreign_keys_list(dest_cur, disabled_fks, lg)
                dest_conn.commit()
        except Exception:
            pass
        raise
    finally:
        try:
            dest_cur.close()
        except Exception:
            pass
        try:
            dest_conn.close()
        except Exception:
            pass