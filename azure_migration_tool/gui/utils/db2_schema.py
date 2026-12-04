# Author: S@tish Ch@uhan

"""
DB2-specific schema query utilities.
Uses SYSCAT views instead of INFORMATION_SCHEMA.

Also includes database-agnostic helper functions that work with both SQL Server and DB2.

JDBC/jaydebeapi returns Java objects (e.g. java.lang.String); convert to Python str/int
at read time so .upper(), .split(), etc. work correctly.
"""

import logging
from typing import List, Tuple, Optional, Any, Dict
from dataclasses import dataclass

try:
    from gui.utils.db_types import is_mysql_db_type
except ImportError:
    from azure_migration_tool.gui.utils.db_types import is_mysql_db_type


def _py_str(val: Any) -> str:
    """Convert a cursor value to Python str (handles JDBC/Java types)."""
    if val is None:
        return ""
    return str(val).strip()


def _py_int(val: Any) -> int:
    """Convert a cursor value to Python int (handles JDBC/Java types)."""
    if val is None:
        return 0
    try:
        return int(val)
    except (TypeError, ValueError):
        return 0


@dataclass
class DB2Table:
    """DB2 table info."""
    schema_name: str
    table_name: str


@dataclass
class DB2Column:
    """DB2 column info."""
    schema_name: str
    table_name: str
    column_name: str
    data_type: str
    length: int
    scale: int
    nullable: bool
    default: str


@dataclass
class DB2Index:
    """DB2 index info."""
    schema_name: str
    index_name: str
    table_name: str
    unique: bool
    columns: List[str]


@dataclass
class DB2Constraint:
    """DB2 constraint info."""
    schema_name: str
    constraint_name: str
    table_name: str
    constraint_type: str
    definition: str


def is_db2_connection(conn) -> bool:
    """Check if a connection is to a DB2 database."""
    # Check connection type
    conn_class_name = type(conn).__module__ + '.' + type(conn).__name__
    if 'jaydebeapi' in conn_class_name.lower():
        return True
    if 'db2' in conn_class_name.lower():
        return True
    # Try to detect by cursor behavior
    try:
        cur = conn.cursor()
        # Try a DB2-specific query
        cur.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")
        cur.fetchone()
        return True
    except:
        return False


def fetch_db2_tables(cursor, schema: Optional[str] = None) -> List[DB2Table]:
    """
    Fetch tables from DB2 database.
    
    Args:
        cursor: Database cursor
        schema: Optional schema name to filter (e.g., user's schema)
    """
    if schema:
        cursor.execute("""
            SELECT TABSCHEMA, TABNAME 
            FROM SYSCAT.TABLES 
            WHERE TYPE = 'T' 
            AND TABSCHEMA = ?
            ORDER BY TABSCHEMA, TABNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT TABSCHEMA, TABNAME 
            FROM SYSCAT.TABLES 
            WHERE TYPE = 'T' 
            AND TABSCHEMA NOT LIKE 'SYS%'
            ORDER BY TABSCHEMA, TABNAME
        """)
    
    tables = []
    for row in cursor.fetchall():
        tables.append(DB2Table(
            schema_name=_py_str(row[0]),
            table_name=_py_str(row[1])
        ))
    return tables


def fetch_db2_views(cursor, schema: Optional[str] = None) -> List[Tuple[str, str]]:
    """Fetch views from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT VIEWSCHEMA, VIEWNAME 
            FROM SYSCAT.VIEWS 
            WHERE VIEWSCHEMA = ?
            ORDER BY VIEWSCHEMA, VIEWNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT VIEWSCHEMA, VIEWNAME 
            FROM SYSCAT.VIEWS 
            WHERE VIEWSCHEMA NOT LIKE 'SYS%'
            ORDER BY VIEWSCHEMA, VIEWNAME
        """)
    
    return [(_py_str(row[0]), _py_str(row[1])) for row in cursor.fetchall()]


def fetch_db2_procedures(cursor, schema: Optional[str] = None) -> List[Tuple[str, str]]:
    """Fetch stored procedures from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT ROUTINESCHEMA, ROUTINENAME 
            FROM SYSCAT.ROUTINES 
            WHERE ROUTINETYPE = 'P'
            AND ROUTINESCHEMA = ?
            ORDER BY ROUTINESCHEMA, ROUTINENAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT ROUTINESCHEMA, ROUTINENAME 
            FROM SYSCAT.ROUTINES 
            WHERE ROUTINETYPE = 'P'
            AND ROUTINESCHEMA NOT LIKE 'SYS%'
            ORDER BY ROUTINESCHEMA, ROUTINENAME
        """)
    
    return [(_py_str(row[0]), _py_str(row[1])) for row in cursor.fetchall()]


def fetch_db2_functions(cursor, schema: Optional[str] = None) -> List[Tuple[str, str]]:
    """Fetch functions from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT ROUTINESCHEMA, ROUTINENAME 
            FROM SYSCAT.ROUTINES 
            WHERE ROUTINETYPE = 'F'
            AND ROUTINESCHEMA = ?
            ORDER BY ROUTINESCHEMA, ROUTINENAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT ROUTINESCHEMA, ROUTINENAME 
            FROM SYSCAT.ROUTINES 
            WHERE ROUTINETYPE = 'F'
            AND ROUTINESCHEMA NOT LIKE 'SYS%'
            ORDER BY ROUTINESCHEMA, ROUTINENAME
        """)
    
    return [(_py_str(row[0]), _py_str(row[1])) for row in cursor.fetchall()]


def fetch_db2_triggers(cursor, schema: Optional[str] = None) -> List[Tuple[str, str, str]]:
    """Fetch triggers from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT TRIGSCHEMA, TRIGNAME, TABNAME 
            FROM SYSCAT.TRIGGERS 
            WHERE TRIGSCHEMA = ?
            ORDER BY TRIGSCHEMA, TRIGNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT TRIGSCHEMA, TRIGNAME, TABNAME 
            FROM SYSCAT.TRIGGERS 
            WHERE TRIGSCHEMA NOT LIKE 'SYS%'
            ORDER BY TRIGSCHEMA, TRIGNAME
        """)
    
    return [(_py_str(row[0]), _py_str(row[1]), _py_str(row[2])) for row in cursor.fetchall()]


def fetch_db2_sequences(cursor, schema: Optional[str] = None) -> List[Tuple[str, str]]:
    """Fetch sequences from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT SEQSCHEMA, SEQNAME 
            FROM SYSCAT.SEQUENCES 
            WHERE SEQSCHEMA = ?
            AND SEQTYPE = 'S'
            ORDER BY SEQSCHEMA, SEQNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT SEQSCHEMA, SEQNAME 
            FROM SYSCAT.SEQUENCES 
            WHERE SEQSCHEMA NOT LIKE 'SYS%'
            AND SEQTYPE = 'S'
            ORDER BY SEQSCHEMA, SEQNAME
        """)
    
    return [(_py_str(row[0]), _py_str(row[1])) for row in cursor.fetchall()]


def fetch_db2_columns(cursor, schema: str, table_name: str) -> List[DB2Column]:
    """Fetch columns for a table from DB2 database."""
    cursor.execute("""
        SELECT COLNAME, TYPENAME, LENGTH, SCALE, NULLS, DEFAULT
        FROM SYSCAT.COLUMNS
        WHERE TABSCHEMA = ? AND TABNAME = ?
        ORDER BY COLNO
    """, [schema, table_name])
    
    columns = []
    for row in cursor.fetchall():
        columns.append(DB2Column(
            schema_name=schema,
            table_name=table_name,
            column_name=_py_str(row[0]),
            data_type=_py_str(row[1]),
            length=_py_int(row[2]),
            scale=_py_int(row[3]),
            nullable=_py_str(row[4]) == 'Y',
            default=_py_str(row[5])
        ))
    return columns


def fetch_db2_indexes(cursor, schema: Optional[str] = None) -> List[DB2Index]:
    """Fetch indexes from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT INDSCHEMA, INDNAME, TABNAME, UNIQUERULE, COLNAMES
            FROM SYSCAT.INDEXES
            WHERE INDSCHEMA = ?
            ORDER BY INDSCHEMA, INDNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT INDSCHEMA, INDNAME, TABNAME, UNIQUERULE, COLNAMES
            FROM SYSCAT.INDEXES
            WHERE INDSCHEMA NOT LIKE 'SYS%'
            ORDER BY INDSCHEMA, INDNAME
        """)
    
    indexes = []
    for row in cursor.fetchall():
        # Parse column names from the COLNAMES column (convert to Python str for .split())
        col_str = _py_str(row[4])
        columns = [c.strip().lstrip('+').lstrip('-') for c in col_str.split() if c.strip()]
        
        indexes.append(DB2Index(
            schema_name=_py_str(row[0]),
            index_name=_py_str(row[1]),
            table_name=_py_str(row[2]),
            unique=_py_str(row[3]) in ('U', 'P'),
            columns=columns
        ))
    return indexes


def fetch_db2_primary_keys(cursor, schema: Optional[str] = None) -> List[Dict[str, Any]]:
    """Fetch primary keys from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME
            FROM SYSCAT.TABCONST
            WHERE TYPE = 'P'
            AND TABSCHEMA = ?
            ORDER BY TABSCHEMA, TABNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME
            FROM SYSCAT.TABCONST
            WHERE TYPE = 'P'
            AND TABSCHEMA NOT LIKE 'SYS%'
            ORDER BY TABSCHEMA, TABNAME
        """)
    
    pks = []
    for row in cursor.fetchall():
        pks.append({
            'constraint_name': _py_str(row[0]),
            'schema_name': _py_str(row[1]),
            'table_name': _py_str(row[2])
        })
    return pks


def fetch_db2_foreign_keys(cursor, schema: Optional[str] = None) -> List[Dict[str, Any]]:
    """Fetch foreign keys from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME, REFTABSCHEMA, REFTABNAME
            FROM SYSCAT.REFERENCES
            WHERE TABSCHEMA = ?
            ORDER BY TABSCHEMA, CONSTNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME, REFTABSCHEMA, REFTABNAME
            FROM SYSCAT.REFERENCES
            WHERE TABSCHEMA NOT LIKE 'SYS%'
            ORDER BY TABSCHEMA, CONSTNAME
        """)
    
    fks = []
    for row in cursor.fetchall():
        fks.append({
            'constraint_name': _py_str(row[0]),
            'schema_name': _py_str(row[1]),
            'table_name': _py_str(row[2]),
            'ref_schema': _py_str(row[3]),
            'ref_table': _py_str(row[4])
        })
    return fks


def fetch_db2_check_constraints(cursor, schema: Optional[str] = None) -> List[Dict[str, Any]]:
    """Fetch check constraints from DB2 database."""
    if schema:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME, TEXT
            FROM SYSCAT.CHECKS
            WHERE TABSCHEMA = ?
            ORDER BY TABSCHEMA, CONSTNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT CONSTNAME, TABSCHEMA, TABNAME, TEXT
            FROM SYSCAT.CHECKS
            WHERE TABSCHEMA NOT LIKE 'SYS%'
            ORDER BY TABSCHEMA, CONSTNAME
        """)
    
    checks = []
    for row in cursor.fetchall():
        checks.append({
            'constraint_name': _py_str(row[0]),
            'schema_name': _py_str(row[1]),
            'table_name': _py_str(row[2]),
            'definition': _py_str(row[3])
        })
    return checks


def fetch_db2_view_definition(cursor, schema: str, view_name: str) -> Optional[str]:
    """
    Fetch view definition text from DB2. Uses TEXT column; if SEQNO exists, concatenates parts.
    Returns None if view not found or definition not readable (e.g. no SELECT on SYSCAT.VIEWS.TEXT).
    """
    # Try simple TEXT first (works when no SEQNO or single row)
    try:
        cursor.execute("""
            SELECT TEXT FROM SYSCAT.VIEWS
            WHERE VIEWSCHEMA = ? AND VIEWNAME = ?
        """, [schema, view_name])
        rows = cursor.fetchall()
        if rows and len(rows) == 1 and rows[0][0]:
            return _py_str(rows[0][0]).strip()
        if rows and len(rows) > 1:
            return "\n".join(_py_str(r[0]) for r in rows if r[0]).strip()
    except Exception:
        pass
    # Try with SEQNO for multi-part view text (some DB2 versions)
    try:
        cursor.execute("""
            SELECT SEQNO, TEXT
            FROM SYSCAT.VIEWS
            WHERE VIEWSCHEMA = ? AND VIEWNAME = ?
            ORDER BY SEQNO
        """, [schema, view_name])
        rows = cursor.fetchall()
        if not rows:
            return None
        parts = []
        for row in rows:
            if len(row) >= 2 and row[1] is not None:
                parts.append(_py_str(row[1]))
            elif len(row) >= 1 and row[0] is not None:
                parts.append(_py_str(row[0]))
        return "\n".join(parts).strip() if parts else None
    except Exception:
        return None


def fetch_db2_routine_body(cursor, schema: str, routine_name: str, routine_type: str = "P") -> Optional[str]:
    """
    Fetch stored procedure or function body from SYSCAT.ROUTINES (BODY column).
    routine_type: 'P' for procedure, 'F' for function.
    Returns None if not found or not readable.
    """
    try:
        cursor.execute("""
            SELECT BODY FROM SYSCAT.ROUTINES
            WHERE ROUTINESCHEMA = ? AND ROUTINENAME = ? AND ROUTINETYPE = ?
        """, [schema, routine_name, routine_type])
        row = cursor.fetchone()
        return _py_str(row[0]) if row and row[0] else None
    except Exception:
        return None


def fetch_db2_trigger_definition(cursor, schema: str, trigger_name: str) -> Optional[str]:
    """Fetch trigger definition from DB2. Uses TRIGDEF if available."""
    try:
        cursor.execute("""
            SELECT TRIGDEF FROM SYSCAT.TRIGGERS
            WHERE TRIGSCHEMA = ? AND TRIGNAME = ?
        """, [schema, trigger_name])
        row = cursor.fetchone()
        return _py_str(row[0]) if row and row[0] else None
    except Exception:
        return None


def fetch_db2_foreign_key_columns(cursor, schema: str, table_name: str, constraint_name: str) -> List[Tuple[str, str]]:
    """
    Fetch (parent_column, ref_column) list for a foreign key using SYSCAT.KEYCOLUSE.
    Returns list of (parent_col, referenced_col) in order.
    """
    try:
        # KEYCOLUSE has CONSTNAME, TABSCHEMA, TABNAME, COLNAME, COLSEQ for the dependent table
        # We need referenced table columns too - join with REFKEYNAME and REFTABSCHEMA/REFTABNAME
        cursor.execute("""
            SELECT r.CONSTNAME, r.TABSCHEMA, r.TABNAME, r.REFTABSCHEMA, r.REFTABNAME, r.REFKEYNAME
            FROM SYSCAT.REFERENCES r
            WHERE r.TABSCHEMA = ? AND r.TABNAME = ? AND r.CONSTNAME = ?
        """, [schema, table_name, constraint_name])
        ref_row = cursor.fetchone()
        if not ref_row:
            return []
        ref_schema = _py_str(ref_row[3])
        ref_table = _py_str(ref_row[4])
        ref_key = _py_str(ref_row[5])
        # Get dependent table column order
        cursor.execute("""
            SELECT COLNAME, COLSEQ FROM SYSCAT.KEYCOLUSE
            WHERE CONSTNAME = ? AND TABSCHEMA = ? AND TABNAME = ?
            ORDER BY COLSEQ
        """, [constraint_name, schema, table_name])
        parent_cols = [( _py_str(r[0]), _py_int(r[1]) ) for r in cursor.fetchall()]
        # Get referenced key column order (REFKEYNAME is the PK/UK name on parent)
        cursor.execute("""
            SELECT COLNAME, COLSEQ FROM SYSCAT.KEYCOLUSE
            WHERE CONSTNAME = ? AND TABSCHEMA = ? AND TABNAME = ?
            ORDER BY COLSEQ
        """, [ref_key, ref_schema, ref_table])
        ref_cols = [( _py_str(r[0]), _py_int(r[1]) ) for r in cursor.fetchall()]
        # Match by sequence
        parent_sorted = [c[0] for c in sorted(parent_cols, key=lambda x: x[1])]
        ref_sorted = [c[0] for c in sorted(ref_cols, key=lambda x: x[1])]
        return list(zip(parent_sorted, ref_sorted))
    except Exception:
        return []


def fetch_db2_sequence_details(cursor, schema: Optional[str] = None) -> List[Dict[str, Any]]:
    """Fetch full sequence details (START, INCREMENT, MINVALUE, MAXVALUE, CYCLE, CACHE) for DDL export."""
    if schema:
        cursor.execute("""
            SELECT SEQSCHEMA, SEQNAME, START, INCREMENT, MINVALUE, MAXVALUE, CYCLE, CACHE
            FROM SYSCAT.SEQUENCES
            WHERE SEQSCHEMA = ? AND SEQTYPE = 'S'
            ORDER BY SEQSCHEMA, SEQNAME
        """, [schema])
    else:
        cursor.execute("""
            SELECT SEQSCHEMA, SEQNAME, START, INCREMENT, MINVALUE, MAXVALUE, CYCLE, CACHE
            FROM SYSCAT.SEQUENCES
            WHERE SEQSCHEMA NOT LIKE 'SYS%' AND SEQTYPE = 'S'
            ORDER BY SEQSCHEMA, SEQNAME
        """)
    result = []
    for row in cursor.fetchall():
        result.append({
            'schema_name': _py_str(row[0]),
            'sequence_name': _py_str(row[1]),
            'start': row[2],
            'increment': row[3],
            'minvalue': row[4],
            'maxvalue': row[5],
            'cycle': _py_str(row[6]) == 'Y' if len(row) > 6 else False,
            'cache': row[7] if len(row) > 7 else None,
        })
    return result


def get_db2_schema_objects(conn, object_types: List[str], schema: Optional[str] = None,
                           logger: Optional[logging.Logger] = None) -> Dict[str, Any]:
    """
    Fetch all schema objects from a DB2 database connection.
    
    Args:
        conn: Database connection (jaydebeapi or similar)
        object_types: List of object types to fetch
        schema: Optional schema to filter by
        logger: Optional logger
        
    Returns:
        Dictionary with object type as key and list of objects as value
    """
    cur = conn.cursor()
    result = {}
    
    if 'tables' in object_types:
        if logger:
            logger.info(f"Fetching DB2 tables (schema: {schema or 'all'})...")
        tables = fetch_db2_tables(cur, schema)
        result['tables'] = [(t.schema_name, t.table_name) for t in tables]
        if logger:
            logger.info(f"Found {len(result['tables'])} tables")
    
    if 'views' in object_types:
        if logger:
            logger.info("Fetching DB2 views...")
        result['views'] = fetch_db2_views(cur, schema)
        if logger:
            logger.info(f"Found {len(result['views'])} views")
    
    if 'procedures' in object_types:
        if logger:
            logger.info("Fetching DB2 procedures...")
        result['procedures'] = fetch_db2_procedures(cur, schema)
        if logger:
            logger.info(f"Found {len(result['procedures'])} procedures")
    
    if 'functions' in object_types:
        if logger:
            logger.info("Fetching DB2 functions...")
        result['functions'] = fetch_db2_functions(cur, schema)
        if logger:
            logger.info(f"Found {len(result['functions'])} functions")
    
    if 'triggers' in object_types:
        if logger:
            logger.info("Fetching DB2 triggers...")
        result['triggers'] = fetch_db2_triggers(cur, schema)
        if logger:
            logger.info(f"Found {len(result['triggers'])} triggers")
    
    if 'sequences' in object_types:
        if logger:
            logger.info("Fetching DB2 sequences...")
        result['sequences'] = fetch_db2_sequences(cur, schema)
        if logger:
            logger.info(f"Found {len(result['sequences'])} sequences")
    
    # DB2 doesn't have synonyms in the same way - skip or handle differently
    if 'synonyms' in object_types:
        result['synonyms'] = []  # DB2 uses aliases instead
    
    if 'indexes' in object_types:
        if logger:
            logger.info("Fetching DB2 indexes...")
        indexes = fetch_db2_indexes(cur, schema)
        # Convert to string representation for comparison
        idx_strs = [f"{idx.schema_name}.{idx.index_name} ON {idx.table_name}" for idx in indexes]
        result['indexes'] = '\n'.join(idx_strs)
        if logger:
            logger.info(f"Found {len(indexes)} indexes")
    
    if 'primary_keys' in object_types:
        if logger:
            logger.info("Fetching DB2 primary keys...")
        pks = fetch_db2_primary_keys(cur, schema)
        pk_strs = [f"{pk['schema_name']}.{pk['table_name']}.{pk['constraint_name']}" for pk in pks]
        result['primary_keys'] = '\n'.join(pk_strs)
        if logger:
            logger.info(f"Found {len(pks)} primary keys")
    
    if 'foreign_keys' in object_types:
        if logger:
            logger.info("Fetching DB2 foreign keys...")
        fks = fetch_db2_foreign_keys(cur, schema)
        fk_strs = [f"{fk['schema_name']}.{fk['table_name']}.{fk['constraint_name']} -> {fk['ref_schema']}.{fk['ref_table']}" for fk in fks]
        result['foreign_keys'] = '\n'.join(fk_strs)
        if logger:
            logger.info(f"Found {len(fks)} foreign keys")
    
    if 'check_constraints' in object_types:
        if logger:
            logger.info("Fetching DB2 check constraints...")
        checks = fetch_db2_check_constraints(cur, schema)
        chk_strs = [f"{chk['schema_name']}.{chk['table_name']}.{chk['constraint_name']}" for chk in checks]
        result['check_constraints'] = '\n'.join(chk_strs)
        if logger:
            logger.info(f"Found {len(checks)} check constraints")
    
    # DB2 doesn't have default constraints as separate objects
    if 'default_constraints' in object_types:
        result['default_constraints'] = ''  # Defaults are part of column definitions in DB2
    
    return result


# =============================================================================
# Database-agnostic helper functions
# These work with both SQL Server and DB2
# =============================================================================

def get_tables_query(db_type: str, schema: Optional[str] = None) -> Tuple[str, List]:
    """
    Get the SQL query and parameters to list tables.
    
    Args:
        db_type: 'sqlserver', 'db2', 'mysql', or 'mariadb'
        schema: Optional schema to filter
        
    Returns:
        Tuple of (sql_query, parameters)
    """
    if is_mysql_db_type(db_type):
        if schema:
            return (
                """
                SELECT TABLE_SCHEMA, TABLE_NAME
                FROM information_schema.TABLES
                WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = %s
                ORDER BY TABLE_SCHEMA, TABLE_NAME
                """,
                [schema],
            )
        return (
            """
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM information_schema.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
              AND TABLE_SCHEMA NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')
            ORDER BY TABLE_SCHEMA, TABLE_NAME
            """,
            [],
        )
    if db_type == 'db2':
        if schema:
            return ("""
                SELECT TABSCHEMA, TABNAME 
                FROM SYSCAT.TABLES 
                WHERE TYPE = 'T' AND TABSCHEMA = ?
                ORDER BY TABSCHEMA, TABNAME
            """, [schema])
        else:
            return ("""
                SELECT TABSCHEMA, TABNAME 
                FROM SYSCAT.TABLES 
                WHERE TYPE = 'T' AND TABSCHEMA NOT LIKE 'SYS%'
                ORDER BY TABSCHEMA, TABNAME
            """, [])
    else:  # SQL Server
        return ("""
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_SCHEMA, TABLE_NAME
        """, [])


def get_columns_query(db_type: str, schema: str, table_name: str) -> Tuple[str, List]:
    """
    Get the SQL query and parameters to list columns for a table.
    
    Args:
        db_type: 'sqlserver', 'db2', 'mysql', or 'mariadb'
        schema: Schema name
        table_name: Table name
        
    Returns:
        Tuple of (sql_query, parameters)
    """
    if is_mysql_db_type(db_type):
        return (
            """
            SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            ORDER BY ORDINAL_POSITION
            """,
            [schema, table_name],
        )
    if db_type == 'db2':
        return ("""
            SELECT COLNAME, TYPENAME, LENGTH, 
                   CASE WHEN NULLS = 'Y' THEN 'YES' ELSE 'NO' END
            FROM SYSCAT.COLUMNS
            WHERE TABSCHEMA = ? AND TABNAME = ?
            ORDER BY COLNO
        """, [schema, table_name])
    else:  # SQL Server
        return ("""
            SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION
        """, [schema, table_name])


def get_table_exists_query(db_type: str, schema: str, table_name: str) -> Tuple[str, List]:
    """
    Get the SQL query to check if a table exists.
    
    Args:
        db_type: 'sqlserver', 'db2', 'mysql', or 'mariadb'
        schema: Schema name
        table_name: Table name
        
    Returns:
        Tuple of (sql_query, parameters)
    """
    if is_mysql_db_type(db_type):
        return (
            """
            SELECT COUNT(*) FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND TABLE_TYPE = 'BASE TABLE'
            """,
            [schema, table_name],
        )
    if db_type == 'db2':
        return ("""
            SELECT COUNT(*) FROM SYSCAT.TABLES 
            WHERE TABSCHEMA = ? AND TABNAME = ?
        """, [schema, table_name])
    else:  # SQL Server
        return ("""
            SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        """, [schema, table_name])


def _execute_query(cursor, db_type: str, sql: str, params: List) -> None:
    if is_mysql_db_type(db_type):
        if params:
            cursor.execute(sql, tuple(params))
        else:
            cursor.execute(sql)
        return
    if params:
        cursor.execute(sql, params)
    else:
        cursor.execute(sql)


def fetch_tables_generic(cursor, db_type: str, schema: Optional[str] = None) -> List[Tuple[str, str]]:
    """
    Fetch tables from either SQL Server or DB2.
    
    Args:
        cursor: Database cursor
        db_type: 'sqlserver' or 'db2'
        schema: Optional schema to filter
        
    Returns:
        List of (schema_name, table_name) tuples
    """
    sql, params = get_tables_query(db_type, schema)
    _execute_query(cursor, db_type, sql, params)

    tables = []
    for row in cursor.fetchall():
        schema_name = _py_str(row[0])
        table_name = _py_str(row[1])
        tables.append((schema_name, table_name))
    return tables


def fetch_columns_generic(cursor, db_type: str, schema: str, table_name: str) -> List[Dict[str, Any]]:
    """
    Fetch columns for a table from either SQL Server or DB2.
    
    Args:
        cursor: Database cursor
        db_type: 'sqlserver' or 'db2'
        schema: Schema name
        table_name: Table name
        
    Returns:
        List of column dictionaries with name, type, length, nullable
    """
    sql, params = get_columns_query(db_type, schema, table_name)
    _execute_query(cursor, db_type, sql, params)
    
    columns = []
    for row in cursor.fetchall():
        col_name = _py_str(row[0])
        data_type = _py_str(row[1])
        columns.append({
            'name': col_name,
            'type': data_type,
            'length': _py_int(row[2]) if len(row) > 2 else 0,
            'nullable': _py_str(row[3]) if len(row) > 3 else ''
        })
    return columns


def table_exists_generic(cursor, db_type: str, schema: str, table_name: str) -> bool:
    """
    Check if a table exists in either SQL Server or DB2.
    
    Args:
        cursor: Database cursor
        db_type: 'sqlserver' or 'db2'
        schema: Schema name
        table_name: Table name
        
    Returns:
        True if table exists, False otherwise
    """
    sql, params = get_table_exists_query(db_type, schema, table_name)
    _execute_query(cursor, db_type, sql, params)
    result = cursor.fetchone()
    return result[0] > 0 if result else False


def fetch_indexes_generic(
    cursor,
    db_type: str,
    schema_filter: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Fetch secondary indexes (not PK / unique constraints) with ordered key columns.

    Each item: schema, table, name, type, is_unique, is_primary, columns.
    """
    index_columns: Dict[str, Dict[str, Any]] = {}

    if is_mysql_db_type(db_type):
        if schema_filter:
            sql = """
                SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, NON_UNIQUE, INDEX_TYPE,
                       COLUMN_NAME, SEQ_IN_INDEX
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = %s AND INDEX_NAME <> 'PRIMARY'
                ORDER BY TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
            """
            params: List[Any] = [schema_filter]
        else:
            sql = """
                SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, NON_UNIQUE, INDEX_TYPE,
                       COLUMN_NAME, SEQ_IN_INDEX
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')
                  AND INDEX_NAME <> 'PRIMARY'
                ORDER BY TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
            """
            params = []
        _execute_query(cursor, db_type, sql, params)
        for row in cursor.fetchall():
            schema = _py_str(row[0])
            table = _py_str(row[1])
            iname = _py_str(row[2])
            key = f"{schema}.{table}.{iname}"
            if key not in index_columns:
                index_columns[key] = {
                    "schema": schema,
                    "table": table,
                    "name": iname,
                    "type": _py_str(row[4]) or "INDEX",
                    "is_unique": int(row[3]) == 0 if row[3] is not None else False,
                    "is_primary": False,
                    "columns": [],
                }
            col = _py_str(row[5])
            if col and col not in index_columns[key]["columns"]:
                index_columns[key]["columns"].append(col)
        return list(index_columns.values())

    if db_type == "db2":
        if schema_filter:
            sql = """
                SELECT i.INDSCHEMA, i.TABNAME, i.INDNAME,
                       CASE WHEN i.INDEXTYPE = 'CLUS' THEN 'CLUSTERED' ELSE 'NONCLUSTERED' END,
                       CASE WHEN i.UNIQUERULE = 'U' OR i.UNIQUERULE = 'P' THEN 1 ELSE 0 END,
                       0,
                       COALESCE(ic.COLNAME, '')
                FROM SYSCAT.INDEXES i
                LEFT JOIN SYSCAT.INDEXCOLUSE ic
                  ON i.INDSCHEMA = ic.INDSCHEMA AND i.INDNAME = ic.INDNAME
                WHERE i.INDSCHEMA = ? AND i.UNIQUERULE <> 'P'
                ORDER BY i.INDSCHEMA, i.TABNAME, i.INDNAME, ic.COLSEQ
            """
            params = [schema_filter]
        else:
            sql = """
                SELECT i.INDSCHEMA, i.TABNAME, i.INDNAME,
                       CASE WHEN i.INDEXTYPE = 'CLUS' THEN 'CLUSTERED' ELSE 'NONCLUSTERED' END,
                       CASE WHEN i.UNIQUERULE = 'U' THEN 1 ELSE 0 END,
                       0,
                       COALESCE(ic.COLNAME, '')
                FROM SYSCAT.INDEXES i
                LEFT JOIN SYSCAT.INDEXCOLUSE ic
                  ON i.INDSCHEMA = ic.INDSCHEMA AND i.INDNAME = ic.INDNAME
                WHERE i.INDSCHEMA NOT LIKE 'SYS%' AND i.UNIQUERULE <> 'P'
                ORDER BY i.INDSCHEMA, i.TABNAME, i.INDNAME, ic.COLSEQ
            """
            params = []
        _execute_query(cursor, db_type, sql, params)
        for row in cursor.fetchall():
            key = f"{_py_str(row[0])}.{_py_str(row[1])}.{_py_str(row[2])}"
            if key not in index_columns:
                index_columns[key] = {
                    "schema": _py_str(row[0]),
                    "table": _py_str(row[1]),
                    "name": _py_str(row[2]),
                    "type": _py_str(row[3]),
                    "is_unique": bool(row[4]),
                    "is_primary": False,
                    "columns": [],
                }
            col = _py_str(row[6])
            if col and col not in index_columns[key]["columns"]:
                index_columns[key]["columns"].append(col)
        return list(index_columns.values())

    sql = """
        SELECT s.name, t.name, i.name, i.type_desc, i.is_unique, i.is_primary_key, c.name
        FROM sys.indexes i
        INNER JOIN sys.tables t ON i.object_id = t.object_id
        INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
        LEFT JOIN sys.index_columns ic
          ON i.object_id = ic.object_id AND i.index_id = ic.index_id AND ic.is_included_column = 0
        LEFT JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
        WHERE i.type > 0 AND i.is_primary_key = 0 AND i.is_unique_constraint = 0 AND t.is_ms_shipped = 0
        ORDER BY s.name, t.name, i.name, ic.key_ordinal
    """
    _execute_query(cursor, db_type, sql, [])
    for row in cursor.fetchall():
        key = f"{_py_str(row[0])}.{_py_str(row[1])}.{_py_str(row[2])}"
        if key not in index_columns:
            index_columns[key] = {
                "schema": _py_str(row[0]),
                "table": _py_str(row[1]),
                "name": _py_str(row[2]),
                "type": _py_str(row[3]),
                "is_unique": bool(row[4]),
                "is_primary": bool(row[5]),
                "columns": [],
            }
        col = _py_str(row[6])
        if col and col not in index_columns[key]["columns"]:
            index_columns[key]["columns"].append(col)
    return list(index_columns.values())
