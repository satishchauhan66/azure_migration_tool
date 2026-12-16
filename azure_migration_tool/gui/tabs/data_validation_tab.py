# Author: S@tish Ch@uhan

"""
Data Validation Tab - Row Comparison
"""

import tkinter as tk
from tkinter import ttk, messagebox, scrolledtext, filedialog
from pathlib import Path
import threading
import sys
import pyodbc
import json
from datetime import datetime
from typing import List, Optional, Tuple

# Add parent directories to path
parent_dir = Path(__file__).parent.parent.parent.parent
sys.path.insert(0, str(parent_dir))

from gui.utils.excel_utils import read_excel_file, create_sample_excel
from gui.utils.database_utils import connect_with_msal_cache, connect_to_any_database
from gui.utils.db_types import (
    is_db2_db_type,
    is_mysql_db_type,
    is_sqlserver_db_type,
    default_port_for_db_type,
    mysql_table_ref,
)
from gui.utils.db2_schema import fetch_tables_generic
from gui.utils.canvas_mousewheel import bind_canvas_vertical_scroll
from gui.utils.schema_remap import physical_dest_schema_table, resolve_src_dest_table
from gui.utils.compare_keys import (
    align_pairs_to_cursor_columns,
    db2_order_by_clause,
    distinct_key_count_in_sample,
    fetch_db2_column_names,
    fetch_db2_pk_columns,
    fetch_sqlserver_column_names,
    fetch_sqlserver_pk_columns,
    fetch_sqlserver_rows_matching_composite_keys,
    fetch_mysql_rows_matching_composite_keys,
    fetch_mysql_column_names,
    fetch_mysql_pk_columns,
    format_compare_key_override,
    format_duplicate_key_examples,
    format_key_for_display,
    greedy_expand_key_until_unique_in_sample,
    normalize_compare_key_tuple,
    pair_columns_case_insensitive,
    resolve_compare_key_pairs,
    row_key_tuple,
    sample_key_duplicate_stats,
    sqlserver_order_by_clause,
)
try:
    from src.migration.mydumper_migration import (
        MysqlEndpoint,
        analyze_mysql_table_dependencies,
        format_mysql_table_dependencies_report,
        run_mysql_table_remigration,
    )
    from src.migration.db2_jdbc_remigration import run_db2_table_remigration
except ImportError:
    from azure_migration_tool.src.migration.mydumper_migration import (
        MysqlEndpoint,
        analyze_mysql_table_dependencies,
        format_mysql_table_dependencies_report,
        run_mysql_table_remigration,
    )
    from azure_migration_tool.src.migration.db2_jdbc_remigration import run_db2_table_remigration

# Import log console for streaming logs
try:
    from gui.utils.log_console import log_to_console
    LOG_CONSOLE_AVAILABLE = True
except ImportError:
    LOG_CONSOLE_AVAILABLE = False
    log_to_console = None

# Import driver utilities for handling missing driver errors
try:
    from utils.driver_utils import (
        check_sql_server_odbc_driver,
        install_odbc_via_powershell,
        get_manual_install_instructions,
    )
    DRIVER_UTILS_AVAILABLE = True
except ImportError:
    DRIVER_UTILS_AVAILABLE = False

import logging


def is_driver_missing_error(error_msg: str) -> bool:
    """Check if an error is related to missing ODBC driver."""
    error_str = str(error_msg).upper()
    driver_error_indicators = [
        "IM002",  # Data source name not found
        "IM003",  # Driver not found
        "IM004",  # Driver's SQLAllocHandle failed
        "01000",  # Driver not capable
        "DATA SOURCE NAME NOT FOUND",
        "NO DEFAULT DRIVER",
        "DRIVER NOT FOUND",
        "ODBC DRIVER",
    ]
    return any(indicator in error_str for indicator in driver_error_indicators)


ROW_BY_ROW_MAX_DISCREPANCIES = 100


class DataValidationTab:
    """Data validation (row comparison) tab."""
    
    def __init__(self, parent, main_window):
        self.main_window = main_window
        self.frame = ttk.Frame(parent)
        self.project_path = None
        self._validation_cancel = threading.Event()
        
        self._create_widgets()
        
    def set_project_path(self, project_path):
        """Set the current project path."""
        self.project_path = project_path
    
    def _log(self, message: str, level: int = logging.INFO, context: dict = None):
        """Log message to both the widget and the streaming console with context."""
        # Build context string
        context_str = ""
        if context:
            parts = []
            if 'db' in context:
                parts.append(f"DB:{context['db']}")
            if 'table' in context:
                parts.append(f"Table:{context['table']}")
            if 'config_idx' in context:
                parts.append(f"Config#{context['config_idx']}")
            if 'process' in context:
                parts.append(f"Process:{context['process']}")
            if parts:
                context_str = f"[{', '.join(parts)}] "
        
        full_message = f"{context_str}{message}"
        
        # Log to widget (thread-safe using after())
        def update_widget():
            try:
                if hasattr(self, 'validation_log') and self.validation_log:
                    self.validation_log.insert(tk.END, f"{full_message}\n")
                    self.validation_log.see(tk.END)
            except Exception:
                pass  # Widget might be destroyed
        
        # Schedule widget update on main thread
        try:
            self.frame.after(0, update_widget)
        except Exception:
            pass  # Frame might be destroyed
        
        # Log to streaming console
        if LOG_CONSOLE_AVAILABLE and log_to_console:
            log_to_console(f"[DataValidation] {full_message}", level)
    
    def _update_status(self, status: str, color: str = "black"):
        """Update status label (thread-safe)."""
        def update():
            try:
                self.status_label.config(text=status, fg=color)
            except Exception:
                pass
        try:
            self.frame.after(0, update)
        except Exception:
            pass
    
    def _update_progress(
        self, current: int, total: int, text: str = "", *, update_bar: bool = True
    ):
        """Update progress bar (thread-safe)."""
        def update():
            try:
                if total > 0:
                    percent = (current / total) * 100
                    if update_bar:
                        self.progress_var.set(percent)
                    if text:
                        self.progress_text.config(text=text)
                    elif update_bar:
                        self.progress_text.config(text=f"Progress: {current}/{total} ({percent:.1f}%)")
            except Exception:
                pass
        try:
            self.frame.after(0, update)
        except Exception:
            pass
    
    def _update_stats(self, success: int, failed: int, total: int = None):
        """Update statistics label (thread-safe)."""
        def update():
            try:
                if total is not None:
                    stats_text = f"OK Completed: {success} | Failed: {failed} | Total: {total}"
                else:
                    stats_text = f"OK Completed: {success} | Failed: {failed}"
                self.stats_label.config(text=stats_text)
            except Exception:
                pass
        try:
            self.frame.after(0, update)
        except Exception:
            pass
    
    def _reset_progress(self):
        """Reset progress bar and status."""
        def reset():
            try:
                self.progress_var.set(0)
                self.progress_text.config(text="")
                self.stats_label.config(text="")
                self.status_label.config(text="Ready", fg="gray")
            except Exception:
                pass
        try:
            self.frame.after(0, reset)
        except Exception:
            pass
        
    def _create_widgets(self):
        """Create UI widgets."""
        # Create scrollable canvas
        canvas = tk.Canvas(self.frame)
        scrollbar = ttk.Scrollbar(self.frame, orient="vertical", command=canvas.yview)
        scrollable_frame = ttk.Frame(canvas)
        
        scrollable_frame.bind(
            "<Configure>",
            lambda e: canvas.configure(scrollregion=canvas.bbox("all"))
        )
        
        canvas_frame = canvas.create_window((0, 0), window=scrollable_frame, anchor="nw")
        
        def on_canvas_configure(event):
            canvas_width = event.width
            canvas.itemconfig(canvas_frame, width=canvas_width)
        
        canvas.bind('<Configure>', on_canvas_configure)
        canvas.configure(yscrollcommand=scrollbar.set)
        
        # Title
        title_label = tk.Label(
            scrollable_frame,
            text="Data Validation - Row Comparison",
            font=("Arial", 16, "bold")
        )
        title_label.pack(pady=10)
        
        # Create two-column layout
        main_frame = ttk.Frame(scrollable_frame)
        main_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
        
        # Pack canvas and scrollbar
        canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")
        
        bind_canvas_vertical_scroll(canvas, scrollable_frame)

        # Store reference
        self.scrollable_frame = scrollable_frame
        
        # Left column - Source
        left_frame = ttk.LabelFrame(main_frame, text="Source Database", padding=10)
        left_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=5)
        
        # Use shared variables from main window
        self.src_server_var = self.main_window.shared_src_server
        self.src_db_var = self.main_window.shared_src_db
        self.src_auth_var = self.main_window.shared_src_auth
        self.src_user_var = self.main_window.shared_src_user
        self.src_password_var = self.main_window.shared_src_password
        
        # DB type, port, schema — shared with Schema Validation tab
        self.src_db_type_var = self.main_window.shared_src_db_type
        self.src_port_var = self.main_window.shared_src_port
        self.src_schema_var = self.main_window.shared_src_schema
        
        # Create connection widget for source
        from gui.widgets.connection_widget import ConnectionWidget
        self.src_connection_widget = ConnectionWidget(
            parent=left_frame,
            server_var=self.src_server_var,
            db_var=self.src_db_var,
            auth_var=self.src_auth_var,
            user_var=self.src_user_var,
            password_var=self.src_password_var,
            label_text="",
            row_start=0,
            db_type_var=self.src_db_type_var,
            port_var=self.src_port_var,
            schema_var=self.src_schema_var
        )
        
        # Right column - Destination (using shared variables)
        right_frame = ttk.LabelFrame(main_frame, text="Destination Database", padding=10)
        right_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=5)
        
        # Use shared variables from main window
        self.dest_server_var = self.main_window.shared_dest_server
        self.dest_db_var = self.main_window.shared_dest_db
        self.dest_auth_var = self.main_window.shared_dest_auth
        self.dest_user_var = self.main_window.shared_dest_user
        self.dest_password_var = self.main_window.shared_dest_password
        
        self.dest_db_type_var = self.main_window.shared_dest_db_type
        self.dest_port_var = self.main_window.shared_dest_port
        self.dest_schema_var = self.main_window.shared_dest_schema
        
        # Create connection widget for destination
        from gui.widgets.connection_widget import ConnectionWidget
        self.dest_connection_widget = ConnectionWidget(
            parent=right_frame,
            server_var=self.dest_server_var,
            db_var=self.dest_db_var,
            auth_var=self.dest_auth_var,
            user_var=self.dest_user_var,
            password_var=self.dest_password_var,
            label_text="",
            row_start=0,
            db_type_var=self.dest_db_type_var,
            port_var=self.dest_port_var,
            schema_var=self.dest_schema_var
        )
        
        # Options frame
        options_frame = ttk.LabelFrame(scrollable_frame, text="Validation Options", padding=10)
        options_frame.pack(fill=tk.X, padx=10, pady=10)
        
        tk.Label(
            options_frame,
            text="Table Name (optional, leave empty for all tables):",
        ).pack(anchor=tk.W)
        self.table_name_var = tk.StringVar()
        ttk.Entry(options_frame, textvariable=self.table_name_var, width=50).pack(anchor=tk.W, pady=5)
        tk.Label(
            options_frame,
            text="DB2: use SOURCE_SCHEMA.TABLE or bare TABLE with Source Schema set. "
            "Azure dbo.TABLE needs schema remap (e.g. userid -> dbo).",
            font=("Arial", 8),
            fg="gray",
            wraplength=520,
        ).pack(anchor=tk.W)
        
        self.sample_rows_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(options_frame, text="Sample Row Differences (first 100)", 
                       variable=self.sample_rows_var).pack(anchor=tk.W, pady=5)
        
        sample_size_row = ttk.Frame(options_frame)
        sample_size_row.pack(anchor=tk.W, pady=5)
        tk.Label(sample_size_row, text="Sample size (rows) for row comparison:").pack(side=tk.LEFT)
        self.sample_size_var = tk.IntVar(value=100)
        sample_size_spin = ttk.Spinbox(sample_size_row, from_=1, to=1000, width=6, textvariable=self.sample_size_var)
        sample_size_spin.pack(side=tk.LEFT, padx=5)
        tk.Label(sample_size_row, text="(default 100)").pack(side=tk.LEFT)
        
        tk.Label(
            options_frame,
            text="Compare sample rows by key (optional, comma-separated column names):",
            font=("Arial", 9),
        ).pack(anchor=tk.W, pady=(8, 0))
        self.compare_key_override_var = tk.StringVar(value="")
        ttk.Entry(
            options_frame,
            textvariable=self.compare_key_override_var,
            width=62,
        ).pack(anchor=tk.W, pady=2)
        tk.Label(
            options_frame,
            text="Overrides automatic key: destination PK → source PK → id-like column. "
            "Used for ORDER BY and matching rows in sample comparison. "
            "After selecting a result row, use “Suggest compare key” in the detail panel "
            "to fill this from a sample.",
            font=("Arial", 8),
            fg="gray",
            wraplength=520,
        ).pack(anchor=tk.W)
        
        self.use_exact_count_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(options_frame, text="Use Exact COUNT(*) (slower but more accurate)", 
                       variable=self.use_exact_count_var).pack(anchor=tk.W, pady=5)

        self.row_by_row_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            options_frame,
            text="Row-by-row compare (table name optional — blank compares all tables)",
            variable=self.row_by_row_var,
            command=self._toggle_row_by_row_options,
        ).pack(anchor=tk.W, pady=(8, 2))
        self.row_by_row_hint = tk.Label(
            options_frame,
            text="Compares every row by key (PK or override below). Use after mysqldump / logical migration. "
            "Leave table name empty to run on all source tables (can take a long time). Turns on exact counts.",
            font=("Arial", 8),
            fg="gray",
            wraplength=520,
        )
        self.row_by_row_hint.pack(anchor=tk.W)
        self.row_by_row_batch_row = ttk.Frame(options_frame)
        tk.Label(self.row_by_row_batch_row, text="Rows per batch:").pack(side=tk.LEFT)
        self.row_by_row_batch_var = tk.IntVar(value=500)
        ttk.Spinbox(
            self.row_by_row_batch_row,
            from_=50,
            to=5000,
            width=6,
            textvariable=self.row_by_row_batch_var,
        ).pack(side=tk.LEFT, padx=6)
        tk.Label(self.row_by_row_batch_row, text="(larger = faster, more memory)").pack(side=tk.LEFT)
        
        self.check_identity_reseed_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(options_frame, text="Check identity vs max ID (post-migration reseed risk)", 
                       variable=self.check_identity_reseed_var).pack(anchor=tk.W, pady=5)
        tk.Label(options_frame, text="Reseed: After DB2 to SQL migration, identity can be lower than max ID in child tables; new inserts then cause duplicate-key errors. This check flags tables that need DBCC CHECKIDENT RESEED.", 
                 font=("Arial", 8), fg="gray", wraplength=520).pack(anchor=tk.W, padx=(20, 0))
        
        remap_frame = ttk.LabelFrame(options_frame, text="Schema remap (optional)", padding=6)
        remap_frame.pack(fill=tk.X, pady=(10, 0))
        self.schema_remap_enabled_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            remap_frame,
            text="Use different schema on destination (same table name)",
            variable=self.schema_remap_enabled_var,
        ).pack(anchor=tk.W)
        remap_row = ttk.Frame(remap_frame)
        remap_row.pack(anchor=tk.W, pady=4)
        tk.Label(remap_row, text="Source schema:").pack(side=tk.LEFT, padx=(0, 4))
        self.schema_remap_from_var = tk.StringVar(value="")
        ttk.Entry(remap_row, textvariable=self.schema_remap_from_var, width=18).pack(side=tk.LEFT, padx=2)
        tk.Label(remap_row, text="Destination schema:").pack(side=tk.LEFT, padx=(12, 4))
        self.schema_remap_to_var = tk.StringVar(value="dbo")
        ttk.Entry(remap_row, textvariable=self.schema_remap_to_var, width=18).pack(side=tk.LEFT, padx=2)
        tk.Label(
            remap_frame,
            text="Example: source userid.Orders compared to dbo.Orders on Azure.",
            font=("Arial", 8),
            fg="gray",
            wraplength=520,
        ).pack(anchor=tk.W, pady=(4, 0))
        
        # Excel support frame
        excel_frame = ttk.LabelFrame(scrollable_frame, text="Bulk Processing (Excel)", padding=10)
        excel_frame.pack(fill=tk.X, padx=10, pady=10)
        
        excel_btn_frame = ttk.Frame(excel_frame)
        excel_btn_frame.pack(fill=tk.X)
        
        ttk.Button(excel_btn_frame, text="Download Sample Template", 
                  command=lambda: self._download_template("data_validation")).pack(side=tk.LEFT, padx=5)
        ttk.Button(excel_btn_frame, text="Upload Excel File", 
                  command=self._upload_excel).pack(side=tk.LEFT, padx=5)
        
        self.excel_file_var = tk.StringVar()
        tk.Label(excel_frame, textvariable=self.excel_file_var, fg="gray").pack(anchor=tk.W, pady=5)
        
        self.excel_configs = []
        
        # Buttons
        btn_frame = ttk.Frame(scrollable_frame)
        btn_frame.pack(pady=10)
        
        self.validate_btn = ttk.Button(btn_frame, text="Start Validation", command=self._start_validation, width=20)
        self.validate_btn.pack(side=tk.LEFT, padx=5)

        self.cancel_btn = ttk.Button(
            btn_frame,
            text="Cancel",
            command=self._request_validation_cancel,
            width=12,
            state=tk.DISABLED,
        )
        self.cancel_btn.pack(side=tk.LEFT, padx=5)
        
        self.bulk_validate_btn = ttk.Button(btn_frame, text="Start Bulk Validation", command=self._start_bulk_validation, 
                                            width=20, state=tk.DISABLED)
        self.bulk_validate_btn.pack(side=tk.LEFT, padx=5)
        
        self.export_btn = ttk.Button(btn_frame, text="Export Report", command=self._export_report, width=20, state=tk.DISABLED)
        self.export_btn.pack(side=tk.LEFT, padx=5)
        
        # Progress and Status Frame
        status_frame = ttk.LabelFrame(scrollable_frame, text="Progress & Status", padding=10)
        status_frame.pack(fill=tk.X, padx=10, pady=10)
        
        # Current status label
        self.status_label = tk.Label(status_frame, text="Ready", font=("Arial", 10, "bold"), fg="gray")
        self.status_label.pack(anchor=tk.W, pady=(0, 5))
        
        # Progress bar
        self.progress_var = tk.DoubleVar()
        self.progress_bar = ttk.Progressbar(status_frame, variable=self.progress_var, maximum=100, length=400, mode='determinate')
        self.progress_bar.pack(fill=tk.X, pady=5)
        
        # Progress text
        self.progress_text = tk.Label(status_frame, text="", fg="blue", font=("Arial", 9))
        self.progress_text.pack(anchor=tk.W, pady=2)
        
        # Stats frame
        stats_frame = ttk.Frame(status_frame)
        stats_frame.pack(fill=tk.X, pady=5)
        
        self.stats_label = tk.Label(stats_frame, text="", font=("Arial", 9), fg="darkgreen")
        self.stats_label.pack(anchor=tk.W)
        
        # Results frame
        results_frame = ttk.LabelFrame(scrollable_frame, text="Validation Results", padding=10)
        results_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
        
        # Filter frame
        filter_frame = ttk.Frame(results_frame)
        filter_frame.pack(fill=tk.X, pady=(0, 10))
        
        tk.Label(filter_frame, text="Filter by Status:").pack(side=tk.LEFT, padx=5)
        
        self.status_filter_var = tk.StringVar(value="All")
        status_filter_combo = ttk.Combobox(filter_frame, textvariable=self.status_filter_var,
                                          values=["All", "Match OK", "Mismatch", "Error", "Missing", "Reseed (warn)"],
                                          state="readonly", width=15)
        status_filter_combo.pack(side=tk.LEFT, padx=5)
        status_filter_combo.bind("<<ComboboxSelected>>", lambda e: self._filter_results())
        
        tk.Label(filter_frame, text="Search:").pack(side=tk.LEFT, padx=(20, 5))
        self.search_var = tk.StringVar()
        search_entry = ttk.Entry(filter_frame, textvariable=self.search_var, width=20)
        search_entry.pack(side=tk.LEFT, padx=5)
        search_entry.bind("<KeyRelease>", lambda e: self._filter_results())
        
        ttk.Button(filter_frame, text="Clear Filter", command=self._clear_filter).pack(side=tk.LEFT, padx=5)
        
        # Detail panel (above tree so it's visible when a row is selected)
        detail_frame = ttk.LabelFrame(results_frame, text="Detail — select a row below", padding=8)
        detail_frame.pack(fill=tk.X, pady=(0, 8))
        self.detail_placeholder = tk.Label(detail_frame, text="Select a row to see details and sample comparison.", fg="gray", font=("Arial", 9))
        self.detail_placeholder.pack(anchor=tk.W)
        self.detail_content_frame = ttk.Frame(detail_frame)
        self.detail_content_frame.pack(fill=tk.X, pady=(4, 0))
        # Copy reseed script button is added only when an Identity reseed row is selected (see _on_result_select)
        
        # Store all items for filtering
        self.all_tree_items = []
        
        # Treeview for results
        tree_frame = ttk.Frame(results_frame)
        tree_frame.pack(fill=tk.BOTH, expand=True)
        
        scrollbar = ttk.Scrollbar(tree_frame)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        
        # height=12 shows ~12 rows so Validation Results area is visible
        self.results_tree = ttk.Treeview(tree_frame, columns=("Type", "DB", "Source", "Destination", "Status", "Differences"), 
                                         show="tree headings", yscrollcommand=scrollbar.set, height=12)
        scrollbar.config(command=self.results_tree.yview)
        
        self.results_tree.heading("#0", text="Table", command=lambda: self._sort_treeview("#0"))
        self.results_tree.heading("Type", text="Type", command=lambda: self._sort_treeview("Type"))
        self.results_tree.heading("DB", text="Database", command=lambda: self._sort_treeview("DB"))
        self.results_tree.heading("Source", text="Source Rows", command=lambda: self._sort_treeview("Source"))
        self.results_tree.heading("Destination", text="Dest Rows", command=lambda: self._sort_treeview("Destination"))
        self.results_tree.heading("Status", text="Status", command=lambda: self._sort_treeview("Status"))
        self.results_tree.heading("Differences", text="Differences", command=lambda: self._sort_treeview("Differences"))
        
        self.results_tree.column("#0", width=180)
        self.results_tree.column("Type", width=100)
        self.results_tree.column("DB", width=220)
        self.results_tree.column("Source", width=100)
        self.results_tree.column("Destination", width=100)
        self.results_tree.column("Status", width=100)
        self.results_tree.column("Differences", width=180)
        
        self.treeview_sort_reverse = {}
        
        self.results_tree.tag_configure("validation_fail", foreground="#b91c1c")
        self.results_tree.pack(fill=tk.BOTH, expand=True)
        self.results_tree.bind("<<TreeviewSelect>>", self._on_result_select)
        self.results_tree.bind("<Double-1>", self._on_result_double_click)
        self._remigrate_busy = False
        
        # Log output
        log_frame = ttk.LabelFrame(scrollable_frame, text="Validation Log", padding=10)
        log_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
        
        self.validation_log = scrolledtext.ScrolledText(log_frame, height=10, wrap=tk.WORD)
        self.validation_log.pack(fill=tk.BOTH, expand=True)
        
        self.validation_results = {}
        self._last_sample_export_data = None  # for Export sample (top 100) to Excel
        self._cached_driver = None  # Cache the detected driver

    def _remap_settings(self) -> dict:
        """Current schema-remap UI settings for resolve helpers."""
        return {
            "remap_enabled": bool(
                getattr(self, "schema_remap_enabled_var", None)
                and self.schema_remap_enabled_var.get()
            ),
            "remap_from": (
                (self.schema_remap_from_var.get() if getattr(self, "schema_remap_from_var", None) else "")
                or ""
            ),
            "remap_to": (
                (self.schema_remap_to_var.get() if getattr(self, "schema_remap_to_var", None) else "")
                or ""
            ),
        }

    def _physical_dest_schema_table(self, src_schema: str, table_name: str):
        """Destination (schema, table) to query for a given source schema.table."""
        return physical_dest_schema_table(
            src_schema,
            table_name,
            **self._remap_settings(),
        )

    def _qual_table_ref(self, schema: str, name: str, db_type: str) -> str:
        t = (db_type or "sqlserver").strip().lower()
        if is_mysql_db_type(t):
            return mysql_table_ref(schema, name)
        if t == "db2":
            return f'"{schema}"."{name}"'
        return f"[{schema}].[{name}]"

    def _sqlserver_partition_row_count(self, cur, schema: str, name: str) -> int:
        cur.execute(
            """
            SELECT SUM(p.rows)
            FROM sys.partitions p
            JOIN sys.tables t ON p.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
            """,
            (schema, name),
        )
        return int(cur.fetchone()[0] or 0)

    def _mysql_row_count(
        self,
        cur,
        schema: str,
        name: str,
        table_ref: str,
        *,
        use_exact: bool,
    ) -> int:
        if use_exact:
            cur.execute(f"SELECT COUNT(*) FROM {table_ref}")
            return int(cur.fetchone()[0])
        cur.execute(
            """
            SELECT TABLE_ROWS FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            """,
            (schema, name),
        )
        row = cur.fetchone()
        fast = int(row[0]) if row and row[0] is not None else -1
        if fast < 0:
            cur.execute(f"SELECT COUNT(*) FROM {table_ref}")
            return int(cur.fetchone()[0])
        return fast

    def _table_row_count(
        self,
        cur,
        schema: str,
        name: str,
        table_ref: str,
        db_type: str,
        *,
        use_exact: bool,
    ) -> int:
        if is_mysql_db_type(db_type):
            return self._mysql_row_count(
                cur, schema, name, table_ref, use_exact=use_exact
            )
        if use_exact:
            cur.execute(f"SELECT COUNT(*) FROM {table_ref}")
            return int(cur.fetchone()[0])
        return self._sqlserver_partition_row_count(cur, schema, name)

    def _resolve_src_dest_table(
        self,
        table_spec: str,
        *,
        src_is_db2: bool,
        src_db_type: str = "",
        default_src_schema: str = "",
    ):
        """Resolve source/dest schemas for a user or catalog table name."""
        return resolve_src_dest_table(
            table_spec,
            src_is_db2=src_is_db2,
            src_db_type=src_db_type or self.src_db_type_var.get(),
            default_src_schema=default_src_schema or "",
            dest_database=(self.dest_db_var.get() or "").strip(),
            dest_db_type=(self.dest_db_type_var.get() or "").strip(),
            **self._remap_settings(),
        )
    
    def _get_odbc_driver(self):
        """Auto-detect the best available ODBC driver."""
        if self._cached_driver:
            self._log(f"Using cached ODBC driver: {self._cached_driver}", logging.DEBUG, {"process": "DriverDetection"})
            return self._cached_driver
        
        self._log("Detecting ODBC driver...", logging.DEBUG, {"process": "DriverDetection"})
        drivers = pyodbc.drivers()
        self._log(f"Available drivers: {', '.join(drivers)}", logging.DEBUG, {"process": "DriverDetection"})
        
        preferred = [
            "ODBC Driver 18 for SQL Server",
            "ODBC Driver 17 for SQL Server",
            "ODBC Driver 13 for SQL Server",
            "SQL Server",
        ]
        
        for name in preferred:
            if name in drivers:
                self._cached_driver = name
                self._log(f"[OK] Selected ODBC driver: {name}", logging.INFO, {"process": "DriverDetection"})
                return name
        
        # Fallback: find any SQL Server driver
        for d in drivers:
            if "SQL Server" in d:
                self._cached_driver = d
                self._log(f"[OK] Selected fallback ODBC driver: {d}", logging.WARNING, {"process": "DriverDetection"})
                return d
        
        # Last resort - return the most common one and hope it works
        self._log(f"[WARN] No ODBC driver found, using default: ODBC Driver 17 for SQL Server", logging.WARNING, {"process": "DriverDetection"})
        return "ODBC Driver 17 for SQL Server"
        
    def _get_connection_string(self, server, database, auth, user, password):
        """Build connection string with auto-detected driver."""
        driver_name = self._get_odbc_driver()
        driver = "{" + driver_name + "}"
        
        # Log password status (but not the actual password)
        password_status = "provided" if password else "missing"
        self._log(f"Building connection string: Server={server}, Database={database}, Auth={auth}, User={user}, Password={password_status}", 
                 logging.DEBUG, {"process": "ConnectionString"})
        
        if auth == "entra_mfa":
            conn_str = f"DRIVER={driver};SERVER={server};DATABASE={database};Authentication=ActiveDirectoryInteractive;UID={user}"
            self._log(f"  Using Entra MFA authentication", logging.DEBUG, {"process": "ConnectionString"})
        elif auth == "entra_password":
            conn_str = f"DRIVER={driver};SERVER={server};DATABASE={database};Authentication=ActiveDirectoryPassword;UID={user};PWD={password or ''}"
            self._log(f"  Using Entra Password authentication (password: {'***' if password else '(empty)'})", logging.DEBUG, {"process": "ConnectionString"})
        elif auth == "sql":
            conn_str = f"DRIVER={driver};SERVER={server};DATABASE={database};UID={user};PWD={password or ''}"
            self._log(f"  Using SQL authentication (password: {'***' if password else '(empty)'})", logging.DEBUG, {"process": "ConnectionString"})
        else:  # windows
            conn_str = f"DRIVER={driver};SERVER={server};DATABASE={database};Trusted_Connection=yes"
            self._log(f"  Using Windows authentication", logging.DEBUG, {"process": "ConnectionString"})
            
        return conn_str

    def _set_validation_ui_busy(self, busy: bool) -> None:
        def update() -> None:
            try:
                self.validate_btn.config(state=tk.DISABLED if busy else tk.NORMAL)
                self.cancel_btn.config(state=tk.NORMAL if busy else tk.DISABLED)
                if hasattr(self, "bulk_validate_btn"):
                    if busy:
                        self.bulk_validate_btn.config(state=tk.DISABLED)
                    elif getattr(self, "excel_configs", None):
                        self.bulk_validate_btn.config(state=tk.NORMAL)
                    else:
                        self.bulk_validate_btn.config(state=tk.DISABLED)
            except Exception:
                pass

        try:
            self.frame.after(0, update)
        except Exception:
            pass

    def _request_validation_cancel(self) -> None:
        self._validation_cancel.set()
        self._log("Cancel requested — stopping after the current step...", logging.WARNING)
        self._update_status("Cancelling validation...", "orange")

    def _get_source_table_list(
        self,
        src_cur,
        *,
        src_db_type_l: str,
        src_schema,
        table_name: str,
        context: dict,
    ) -> List[str]:
        """Tables to validate: one explicit name or all base tables on source."""
        table_name = (table_name or "").strip()
        if table_name:
            self._log(f"Using specified table: {table_name}", logging.INFO, context)
            return [table_name]

        src_is_db2 = src_db_type_l == "db2"
        src_is_mysql = is_mysql_db_type(src_db_type_l)
        self._update_status("Querying for table list...", "blue")
        self._log("Querying source database for table list...", logging.INFO, context)

        if src_is_db2:
            if src_schema:
                src_cur.execute(
                    """
                    SELECT TABSCHEMA, TABNAME
                    FROM SYSCAT.TABLES
                    WHERE TYPE = 'T' AND TABSCHEMA = ?
                    ORDER BY TABSCHEMA, TABNAME
                    """,
                    (src_schema,),
                )
            else:
                src_cur.execute(
                    """
                    SELECT TABSCHEMA, TABNAME
                    FROM SYSCAT.TABLES
                    WHERE TYPE = 'T' AND TABSCHEMA NOT LIKE 'SYS%'
                    ORDER BY TABSCHEMA, TABNAME
                    """
                )
            tables = [
                f"{str(row[0]).strip()}.{str(row[1]).strip()}"
                for row in src_cur.fetchall()
            ]
        elif src_is_mysql:
            tables = [
                f"{s}.{t}"
                for s, t in fetch_tables_generic(src_cur, src_db_type_l, src_schema)
            ]
        else:
            src_cur.execute(
                """
                SELECT TABLE_SCHEMA, TABLE_NAME
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_TYPE = 'BASE TABLE'
                ORDER BY TABLE_SCHEMA, TABLE_NAME
                """
            )
            tables = [
                f"{str(row[0]).strip()}.{str(row[1]).strip()}"
                for row in src_cur.fetchall()
            ]
        self._log(f"Found {len(tables)} table(s) in source database", logging.INFO, context)
        return tables

    def _toggle_row_by_row_options(self) -> None:
        if self.row_by_row_var.get():
            self.row_by_row_batch_row.pack(anchor=tk.W, pady=4)
            self.use_exact_count_var.set(True)
            self.sample_rows_var.set(False)
        else:
            self.row_by_row_batch_row.pack_forget()

    def _dest_column_names(self, dest_cur, dest_db_type: str, schema: str, table: str) -> List[str]:
        dest_db_type = (dest_db_type or "sqlserver").strip().lower()
        if is_mysql_db_type(dest_db_type):
            return fetch_mysql_column_names(dest_cur, schema, table)
        if dest_db_type == "db2":
            return fetch_db2_column_names(dest_cur, schema, table)
        return fetch_sqlserver_column_names(dest_cur, schema, table)

    def _dest_pk_columns(
        self, dest_cur, dest_db_type: str, schema: str, table: str
    ) -> List[str]:
        dest_db_type = (dest_db_type or "sqlserver").strip().lower()
        if is_mysql_db_type(dest_db_type):
            return fetch_mysql_pk_columns(dest_cur, schema, table)
        if dest_db_type == "db2":
            return fetch_db2_pk_columns(dest_cur, schema, table)
        return fetch_sqlserver_pk_columns(dest_cur, schema, table)

    def _fetch_source_page(
        self,
        src_cur,
        src_db_type: str,
        schema: str,
        name: str,
        src_key_order: List[str],
        *,
        limit: int,
        offset: int,
    ) -> Tuple[List[str], List[tuple]]:
        src_db_type = (src_db_type or "sqlserver").strip().lower()
        if src_db_type == "db2":
            src_table_ref = f'"{schema}"."{name}"'
            src_ob = db2_order_by_clause(src_key_order)
            sql = (
                f"SELECT * FROM {src_table_ref}{src_ob} "
                f"OFFSET {int(offset)} ROWS FETCH FIRST {int(limit)} ROWS ONLY"
            )
        elif is_mysql_db_type(src_db_type):
            src_table_ref = mysql_table_ref(schema, name)
            ob_cols = ", ".join(f"`{c}`" for c in src_key_order)
            src_ob = f" ORDER BY {ob_cols}" if ob_cols else ""
            sql = (
                f"SELECT * FROM {src_table_ref}{src_ob} "
                f"LIMIT {int(limit)} OFFSET {int(offset)}"
            )
        else:
            src_table_ref = f"[{schema}].[{name}]"
            src_ob = sqlserver_order_by_clause(src_key_order)
            sql = (
                f"SELECT * FROM {src_table_ref}{src_ob} "
                f"OFFSET {int(offset)} ROWS FETCH NEXT {int(limit)} ROWS ONLY"
            )
        src_cur.execute(sql)
        src_cols = [
            str(d[0]) if d[0] is not None else "" for d in (src_cur.description or [])
        ]
        return src_cols, [tuple(r) for r in src_cur.fetchall()]

    def _run_row_by_row_validation(
        self,
        src_conn,
        dest_conn,
        table_spec: str,
        *,
        src_db: str,
        dest_db: str,
        context: dict,
        progress_scope: Optional[Tuple[int, int]] = None,
    ) -> Optional[str]:
        """Compare every source row to destination by key. Returns 'cancelled' if stopped early."""
        src_db_type_l = (self.src_db_type_var.get() or "sqlserver").strip().lower()
        dest_db_type_l = (self.dest_db_type_var.get() or "sqlserver").strip().lower()
        src_is_db2 = src_db_type_l == "db2"
        try:
            batch = max(50, min(5000, int(self.row_by_row_batch_var.get())))
        except (ValueError, TypeError):
            batch = 500

        schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
            table_spec,
            src_is_db2=src_is_db2,
            src_db_type=src_db_type_l,
            default_src_schema=(self.src_schema_var.get() or "").strip(),
        )
        table = f"{schema}.{name}"
        src_cur = src_conn.cursor()
        dest_cur = dest_conn.cursor()

        if src_is_db2:
            src_cols_meta = fetch_db2_column_names(src_cur, schema, name)
        elif is_mysql_db_type(src_db_type_l):
            src_cols_meta = fetch_mysql_column_names(src_cur, schema, name)
        else:
            src_cols_meta = fetch_sqlserver_column_names(src_cur, schema, name)
        dest_cols_meta = self._dest_column_names(
            dest_cur, dest_db_type_l, dest_schema, dest_name
        )
        col_pairs = pair_columns_case_insensitive(src_cols_meta, dest_cols_meta)
        if not col_pairs:
            raise RuntimeError(f"No matching column names for {table}.")

        if src_is_db2:
            src_pk = fetch_db2_pk_columns(src_cur, schema, name)
        elif is_mysql_db_type(src_db_type_l):
            src_pk = fetch_mysql_pk_columns(src_cur, schema, name)
        else:
            src_pk = fetch_sqlserver_pk_columns(src_cur, schema, name)
        if is_mysql_db_type(dest_db_type_l):
            dest_pk = fetch_mysql_pk_columns(dest_cur, dest_schema, dest_name)
        elif dest_db_type_l == "db2":
            dest_pk = fetch_db2_pk_columns(dest_cur, dest_schema, dest_name)
        else:
            dest_pk = fetch_sqlserver_pk_columns(dest_cur, dest_schema, dest_name)

        override = (self.compare_key_override_var.get() or "").strip() or None
        key_pairs, key_source = resolve_compare_key_pairs(
            col_pairs, dest_pk, src_pk, override
        )
        if not key_pairs:
            raise RuntimeError("Could not resolve comparison key — set compare key columns.")

        src_table_ref = (
            mysql_table_ref(schema, name)
            if is_mysql_db_type(src_db_type_l)
            else f"[{schema}].[{name}]"
        )
        src_cur.execute(f"SELECT COUNT(*) FROM {src_table_ref}")
        total_src = int(src_cur.fetchone()[0])
        dest_table_ref = self._qual_table_ref(
            dest_schema, dest_name, dest_db_type_l
        )
        total_dest = self._table_row_count(
            dest_cur,
            dest_schema,
            dest_name,
            dest_table_ref,
            dest_db_type_l,
            use_exact=True,
        )
        self._log(
            f"Row-by-row: {table} — source {total_src:,} rows, destination {total_dest:,} rows, "
            f"batch {batch}, key ({key_source})",
            logging.INFO,
            context,
        )

        src_key_order = [sc for sc, _ in key_pairs]
        dest_key_cols = [dc for _, dc in key_pairs]
        key_cols_label = ", ".join(dest_key_cols)

        match_count = 0
        mismatch_count = 0
        missing_count = 0
        compared = 0
        first_issues: List[str] = []
        discrepancy_details: List[tuple] = []
        discrepancy_export_rows: List[dict] = []
        dest_duplicate_keys = 0
        key_warning_parts: List[str] = []
        if not dest_pk and not src_pk:
            key_warning_parts.append(
                "No primary key on source or destination — comparison uses fallback key columns. "
                "Set 'Compare sample rows by key' to your business unique key if needed."
            )
        elif not (key_source or "").startswith("PK"):
            key_warning_parts.append(
                f"Comparison key ({key_source}) may not be unique — verify keys match the right rows."
            )

        offset = 0

        cancelled = False
        while offset < total_src:
            if self._validation_cancel.is_set():
                cancelled = True
                break
            src_cols, src_rows = self._fetch_source_page(
                src_cur,
                src_db_type_l,
                schema,
                name,
                src_key_order,
                limit=batch,
                offset=offset,
            )
            if not src_rows:
                break

            def to_dict(cols: List[str], row: tuple) -> dict:
                return dict(zip(cols, row)) if cols else {}

            src_list = [to_dict(src_cols, r) for r in src_rows]
            col_pairs_aligned = align_pairs_to_cursor_columns(
                col_pairs, src_cols, dest_cols_meta
            )
            key_pairs_aligned = align_pairs_to_cursor_columns(
                key_pairs, src_cols, dest_cols_meta
            )
            if not key_pairs_aligned and col_pairs_aligned:
                key_pairs_aligned = [col_pairs_aligned[0]]

            key_tuples = [
                normalize_compare_key_tuple(row_key_tuple(s, key_pairs_aligned, "src"))
                for s in src_list
            ]
            if is_mysql_db_type(dest_db_type_l):
                dest_cols, dest_rows = fetch_mysql_rows_matching_composite_keys(
                    dest_cur,
                    dest_schema,
                    dest_name,
                    dest_key_cols,
                    key_tuples,
                )
            else:
                dest_cols, dest_rows = fetch_sqlserver_rows_matching_composite_keys(
                    dest_cur,
                    dest_schema,
                    dest_name,
                    dest_key_cols,
                    key_tuples,
                )
            dest_list = [to_dict(dest_cols, r) for r in dest_rows]
            col_pairs_aligned = align_pairs_to_cursor_columns(
                col_pairs, src_cols, dest_cols
            )
            key_pairs_aligned = align_pairs_to_cursor_columns(
                key_pairs, src_cols, dest_cols
            )

            dest_by_key: dict = {}
            for d in dest_list:
                kt = normalize_compare_key_tuple(
                    row_key_tuple(d, key_pairs_aligned, "dest")
                )
                if kt in dest_by_key:
                    dest_duplicate_keys += 1
                dest_by_key[kt] = d

            for s in src_list:
                kt = normalize_compare_key_tuple(
                    row_key_tuple(s, key_pairs_aligned, "src")
                )
                key_str = format_key_for_display(kt)
                d = dest_by_key.get(kt)
                if d is None:
                    missing_count += 1
                    if len(first_issues) < 5:
                        first_issues.append(f"missing key {key_str}")
                    if len(discrepancy_details) < ROW_BY_ROW_MAX_DISCREPANCIES:
                        discrepancy_details.append(
                            self._discrepancy_display_tuple(
                                key_str,
                                "Missing on destination",
                                s,
                                None,
                                col_pairs_aligned,
                            )
                        )
                        export_row = {
                            "Key": key_str,
                            "Status": "Missing on destination",
                            "Mismatch_Columns": "ALL",
                        }
                        for sc, dc in col_pairs_aligned:
                            export_row["Source_" + str(dc)] = self._safe_display_value(
                                s.get(sc), max_len=500
                            )
                            export_row["Dest_" + str(dc)] = ""
                        discrepancy_export_rows.append(export_row)
                    continue
                diff_cols = self._diff_columns_for_rows(s, d, col_pairs_aligned)
                if not diff_cols:
                    match_count += 1
                    continue
                mismatch_count += 1
                if len(first_issues) < 5:
                    first_issues.append(
                        f"key {key_str} cols: {', '.join(diff_cols[:5])}"
                    )
                if len(discrepancy_details) < ROW_BY_ROW_MAX_DISCREPANCIES:
                    mismatch_col_set = set(diff_cols)
                    discrepancy_details.append(
                        self._discrepancy_display_tuple(
                            key_str,
                            "Value mismatch",
                            s,
                            d,
                            col_pairs_aligned,
                            mismatch_cols=mismatch_col_set,
                        )
                    )
                    export_row = {
                        "Key": key_str,
                        "Status": "Value mismatch",
                        "Mismatch_Columns": ",".join(diff_cols)[:500],
                    }
                    for sc, dc in col_pairs_aligned:
                        export_row["Source_" + str(dc)] = self._safe_display_value(
                            s.get(sc), max_len=500
                        )
                        export_row["Dest_" + str(dc)] = self._safe_display_value(
                            d.get(dc), max_len=500
                        )
                    discrepancy_export_rows.append(export_row)

            compared += len(src_list)
            offset += len(src_rows)
            pct = min(100, int(compared * 100 / total_src)) if total_src else 100
            row_msg = f"Row-by-row {table}: {pct}% ({compared:,}/{total_src:,})"
            if progress_scope:
                ti, tt = progress_scope
                self._update_progress(
                    compared,
                    total_src,
                    f"Table {ti}/{tt} — {row_msg}",
                    update_bar=False,
                )
            else:
                self._update_progress(compared, total_src, row_msg)

        if dest_duplicate_keys:
            key_warning_parts.append(
                f"Destination returned duplicate rows for the same key in {dest_duplicate_keys:,} "
                "case(s) (last row wins) — check key uniqueness or widen compare key columns."
            )
        if total_dest != total_src and not cancelled:
            key_warning_parts.append(
                f"Row counts differ (source {total_src:,}, destination {total_dest:,})."
            )
        key_warning = "\n".join(key_warning_parts)

        if cancelled:
            status = "Cancelled"
        elif (
            mismatch_count == 0
            and missing_count == 0
            and match_count == total_src
            and total_src == total_dest
            and not dest_duplicate_keys
        ):
            status = "Match OK"
        else:
            status = "Mismatch"
        diff = mismatch_count + missing_count
        detail = (
            f"Row-by-row: {match_count:,} match, {mismatch_count:,} value mismatch, "
            f"{missing_count:,} missing on destination (of {total_src:,}). "
            f"Key [{key_cols_label}] ({key_source})."
        )
        if discrepancy_details:
            detail += f" Showing first {len(discrepancy_details)} issue(s) in detail panel."
        if cancelled:
            detail += f" Stopped early after {compared:,} rows compared."
        if first_issues:
            detail += " Examples: " + "; ".join(first_issues)
        self._log(detail, logging.INFO if status == "Match OK" else logging.WARNING, context)

        result = {
            "type": "row_by_row",
            "table": table,
            "src_count": total_src,
            "dest_count": total_dest,
            "status": status,
            "differences": [detail],
            "match_count": match_count,
            "mismatch_count": mismatch_count,
            "missing_count": missing_count,
            "key_source": key_source,
            "key_columns": dest_key_cols,
            "key_warning": key_warning or None,
            "discrepancy_details": discrepancy_details,
            "discrepancy_export": (
                {
                    "table": table,
                    "key_col": key_cols_label,
                    "key_source": key_source,
                    "rows": discrepancy_export_rows,
                    "key_duplicate_warning": key_warning or None,
                }
                if discrepancy_export_rows
                else None
            ),
        }
        self.validation_results[table] = result
        db_name = f"{src_db} vs {dest_db}"

        def add_result() -> None:
            tree_tags: Tuple[str, ...] = (table,)
            if status not in ("Match OK",):
                tree_tags = (table, "validation_fail")
            item = self.results_tree.insert(
                "",
                tk.END,
                text=table,
                values=(
                    "Row-by-row",
                    db_name,
                    str(total_src),
                    str(total_dest),
                    status,
                    f"{diff} issue(s)" if diff else "0",
                ),
                tags=tree_tags,
            )
            self.all_tree_items.append(item)

        self.frame.after(0, add_result)
        if progress_scope and not cancelled:
            ti, tt = progress_scope
            self._update_progress(
                ti,
                tt,
                f"Finished table {ti}/{tt}: {table}",
            )
        return "cancelled" if cancelled else None

    def _infer_db_type_and_port(self, cfg: dict, server: str, role: str):
        """
        Infer db_type and port for bulk validation when Excel does not specify them.
        Azure SQL (server contains 'database.windows.net') is always treated as sqlserver on 1433
        so we never use DB2 JDBC on port 50000 for Azure SQL.
        role: 'src' or 'dest'
        """
        server_str = (server or "").strip().lower()
        is_azure_sql = "database.windows.net" in server_str and "mysql.database.azure.com" not in server_str
        is_azure_mysql = "mysql.database.azure.com" in server_str
        db_key = "src_db_type" if role == "src" else "dest_db_type"
        port_key = "src_port" if role == "src" else "dest_port"
        ui_db = self.src_db_type_var.get() if role == "src" else self.dest_db_type_var.get()
        ui_port = self.src_port_var.get() if role == "src" else self.dest_port_var.get()
        db_type = (cfg.get(db_key) or ui_db or "sqlserver").strip().lower() if isinstance(cfg.get(db_key), str) else (ui_db or "sqlserver")
        if is_azure_sql and not (cfg.get(db_key) and str(cfg.get(db_key)).strip()):
            db_type = "sqlserver"
        if is_azure_mysql and not (cfg.get(db_key) and str(cfg.get(db_key)).strip()):
            db_type = "mysql"
        port_val = cfg.get(port_key)
        if port_val is not None and str(port_val).strip() != "":
            try:
                port = int(float(port_val))
            except (ValueError, TypeError):
                port = default_port_for_db_type(db_type)
        else:
            port = int(ui_port) if str(ui_port or "").strip().isdigit() else default_port_for_db_type(db_type)
        return db_type, port

    def _start_validation(self):
        """Start data validation in a separate thread."""
        # Validate inputs
        if not self.src_server_var.get():
            messagebox.showerror("Error", "Source server is required!")
            return
        if not self.src_db_var.get():
            messagebox.showerror("Error", "Source database is required!")
            return
        if not self.dest_server_var.get():
            messagebox.showerror("Error", "Destination server is required!")
            return
        if not self.dest_db_var.get():
            messagebox.showerror("Error", "Destination database is required!")
            return
        self._validation_cancel.clear()
        self._set_validation_ui_busy(True)
        self.export_btn.config(state=tk.DISABLED)
        self.results_tree.delete(*self.results_tree.get_children())
        self.all_tree_items = []  # Clear filter items list
        self.validation_log.delete("1.0", tk.END)
        self._reset_progress()
        self._log("Starting data validation...")
        self.validation_results = {}
        self._last_sample_export_data = None
        self._update_status("Starting validation...", "blue")
        
        def run_validation():
            src_db = self.src_db_var.get() or "Source"
            dest_db = self.dest_db_var.get() or "Destination"
            context = {"db": f"{src_db}->{dest_db}", "process": "SingleValidation"}
            
            try:
                self._log("Building connection strings...", logging.DEBUG, context)
                src_conn_str = self._get_connection_string(
                    self.src_server_var.get(),
                    self.src_db_var.get(),
                    self.src_auth_var.get(),
                    self.src_user_var.get(),
                    self.src_password_var.get()
                )
                self._log(f"Source connection: {self.src_server_var.get()}/{src_db}", logging.INFO, context)
                
                dest_conn_str = self._get_connection_string(
                    self.dest_server_var.get(),
                    self.dest_db_var.get(),
                    self.dest_auth_var.get(),
                    self.dest_user_var.get(),
                    self.dest_password_var.get()
                )
                self._log(f"Destination connection: {self.dest_server_var.get()}/{dest_db}", logging.INFO, context)
                
                self._update_status(f"Connecting to {src_db}...", "orange")
                self._log("Connecting to source database...", logging.INFO, context)
                src_conn = connect_to_any_database(
                    server=self.src_server_var.get(),
                    database=self.src_db_var.get(),
                    auth=self.src_auth_var.get(),
                    user=self.src_user_var.get(),
                    password=self.src_password_var.get() or None,
                    db_type=self.src_db_type_var.get(),
                    port=int(self.src_port_var.get() or default_port_for_db_type(self.src_db_type_var.get())),
                    timeout=30
                )
                self._log(f"[OK] Connected to source: {src_db}", logging.INFO, context)
                
                self._update_status(f"Connecting to {dest_db}...", "orange")
                self._log("Connecting to destination database...", logging.INFO, context)
                dest_conn = connect_to_any_database(
                    server=self.dest_server_var.get(),
                    database=self.dest_db_var.get(),
                    auth=self.dest_auth_var.get(),
                    user=self.dest_user_var.get(),
                    password=self.dest_password_var.get() or None,
                    db_type=self.dest_db_type_var.get(),
                    port=int(self.dest_port_var.get() or default_port_for_db_type(self.dest_db_type_var.get())),
                    timeout=30
                )
                self._log(f"[OK] Connected to destination: {dest_db}", logging.INFO, context)

                src_cur = src_conn.cursor()
                dest_cur = dest_conn.cursor()

                table_name = self.table_name_var.get().strip()
                src_db_type_l = (self.src_db_type_var.get() or "sqlserver").strip().lower()
                src_is_db2 = src_db_type_l == "db2"
                src_is_mysql = is_mysql_db_type(src_db_type_l)
                if src_is_db2:
                    src_schema = self.src_schema_var.get().strip().upper() or None
                elif src_is_mysql:
                    sch = self.src_schema_var.get().strip()
                    src_schema = sch or None
                else:
                    src_schema = None

                tables = self._get_source_table_list(
                    src_cur,
                    src_db_type_l=src_db_type_l,
                    src_schema=src_schema,
                    table_name=table_name,
                    context=context,
                )

                if self.row_by_row_var.get():
                    self._update_status(
                        f"Row-by-row comparing {len(tables)} table(s)...",
                        "green",
                    )
                    self._log(
                        f"Row-by-row validation for {len(tables)} table(s)...",
                        logging.INFO,
                        context,
                    )
                    stopped_by_user = False
                    scope = len(tables) > 1
                    for idx, table_spec in enumerate(tables, 1):
                        if self._validation_cancel.is_set():
                            stopped_by_user = True
                            break
                        table_context = {**context, "table": table_spec}
                        self._log(
                            f"[{idx}/{len(tables)}] Row-by-row: {table_spec}",
                            logging.INFO,
                            table_context,
                        )
                        try:
                            ps = (idx, len(tables)) if scope else None
                            if (
                                self._run_row_by_row_validation(
                                    src_conn,
                                    dest_conn,
                                    table_spec,
                                    src_db=src_db,
                                    dest_db=dest_db,
                                    context=table_context,
                                    progress_scope=ps,
                                )
                                == "cancelled"
                            ):
                                stopped_by_user = True
                                break
                        except Exception as rbr_err:
                            err_msg = str(rbr_err)
                            self._log(
                                f"  [X] Row-by-row failed for {table_spec}: {err_msg}",
                                logging.ERROR,
                                table_context,
                            )
                            err_key = f"error:{table_spec}"
                            self.validation_results[err_key] = {
                                "type": "error",
                                "table": table_spec,
                                "error": err_msg,
                            }

                            def add_rbr_error(
                                tbl=table_spec,
                                err=err_msg,
                                ek=err_key,
                                db_name=f"{src_db} vs {dest_db}",
                            ):
                                try:
                                    item = self.results_tree.insert(
                                        "",
                                        tk.END,
                                        text=str(tbl),
                                        values=(
                                            "Row-by-row",
                                            db_name,
                                            "Error",
                                            "Error",
                                            "Error",
                                            err[:200],
                                        ),
                                        tags=(ek,),
                                    )
                                    self.all_tree_items.append(item)
                                except Exception:
                                    pass

                            self.frame.after(0, add_rbr_error)

                    try:
                        src_conn.close()
                    except Exception:
                        pass
                    try:
                        dest_conn.close()
                    except Exception:
                        pass

                    success_count = sum(
                        1
                        for r in self.validation_results.values()
                        if r.get("status") == "Match OK"
                    )
                    total_count = len(self.validation_results) or len(tables)
                    fail_count = total_count - success_count

                    def on_row_by_row_done(stopped=stopped_by_user, n_tables=len(tables)):
                        try:
                            self.export_btn.config(state=tk.NORMAL)
                            if stopped:
                                self._update_progress(
                                    0,
                                    max(1, n_tables),
                                    "Row-by-row validation cancelled",
                                )
                                self._update_status(
                                    "Row-by-row validation cancelled",
                                    "orange",
                                )
                                messagebox.showinfo(
                                    "Cancelled",
                                    "Row-by-row validation was cancelled.\n\n"
                                    "Partial results are shown in the grid.",
                                )
                            else:
                                self._update_progress(
                                    n_tables,
                                    max(1, n_tables),
                                    "Row-by-row compare finished",
                                )
                                self._update_status(
                                    "[OK] Row-by-row validation completed",
                                    "darkgreen",
                                )
                                messagebox.showinfo(
                                    "Success",
                                    "Row-by-row validation completed.\n\n"
                                    f"Tables processed: {len(self.validation_results)} "
                                    f"({success_count} match, {fail_count} mismatch/error).",
                                )
                            self._update_stats(success_count, fail_count, total_count)
                            if self.results_tree.get_children():
                                self.results_tree.see(self.results_tree.get_children()[0])
                        except Exception:
                            pass

                    self.frame.after(0, on_row_by_row_done)
                    return

                self._update_status(f"Validating {len(tables)} table(s)...", "green")
                self._update_progress(0, len(tables), f"Starting validation of {len(tables)} tables...")
                self._log(f"Starting validation of {len(tables)} table(s)...", logging.INFO, context)
                
                # Batched fast path: SQL Server to SQL Server — fetch all row counts in 2 queries instead of 2 per table
                src_counts_batch = {}
                dest_counts_batch = {}
                dest_db_type_l = (self.dest_db_type_var.get() or "sqlserver").strip().lower()
                dest_is_sql = is_sqlserver_db_type(dest_db_type_l) and not is_mysql_db_type(dest_db_type_l)
                if (
                    not table_name
                    and not src_is_db2
                    and not src_is_mysql
                    and dest_is_sql
                    and not self.use_exact_count_var.get()
                    and len(tables) >= 1
                ):
                    try:
                        self._log("Fetching row counts from source and destination in parallel (batch)...", logging.INFO, context)
                        self._update_status("Fetching row counts (source + destination in parallel)...", "blue")
                        src_result = [None]  # mutable holder for thread result
                        dest_result = [None]
                        batch_sql = """
                            SELECT s.name, t.name, SUM(p.rows) AS row_count
                            FROM sys.partitions p
                            JOIN sys.tables t ON p.object_id = t.object_id
                            JOIN sys.schemas s ON t.schema_id = s.schema_id
                            WHERE p.index_id IN (0, 1)
                            GROUP BY s.name, t.name
                        """
                        def fetch_src():
                            try:
                                src_cur.execute(batch_sql)
                                out = {}
                                for row in src_cur.fetchall():
                                    key = f"{row[0]}.{row[1]}"
                                    out[key] = int(row[2] or 0)
                                src_result[0] = out
                            except Exception as e:
                                src_result[0] = {}
                        def fetch_dest():
                            try:
                                dest_cur.execute(batch_sql)
                                out = {}
                                for row in dest_cur.fetchall():
                                    key = f"{row[0]}.{row[1]}"
                                    out[key] = int(row[2] or 0)
                                dest_result[0] = out
                            except Exception as e:
                                dest_result[0] = {}
                        t_src = threading.Thread(target=fetch_src, daemon=True)
                        t_dest = threading.Thread(target=fetch_dest, daemon=True)
                        t_src.start()
                        t_dest.start()
                        t_src.join()
                        t_dest.join()
                        src_counts_batch = src_result[0] or {}
                        dest_counts_batch = dest_result[0] or {}
                        self._log(f"Source batch: {len(src_counts_batch)} table(s) | Destination batch: {len(dest_counts_batch)} table(s)", logging.INFO, context)
                    except Exception as batch_err:
                        self._log(f"Batch row count failed, falling back to per-table: {batch_err}", logging.WARNING, context)
                        src_counts_batch = {}
                        dest_counts_batch = {}
                
                if src_counts_batch and dest_counts_batch:
                    self._log("Using fast path: row counts from batch (no per-table queries).", logging.INFO, context)
                
                validation_cancelled = False
                for idx, table in enumerate(tables, 1):
                    if self._validation_cancel.is_set():
                        validation_cancelled = True
                        self._log(
                            "Validation cancelled by user.",
                            logging.WARNING,
                            context,
                        )
                        break
                    try:
                        schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                            table,
                            src_is_db2=src_is_db2,
                            src_db_type=src_db_type_l,
                            default_src_schema=(src_schema or "") if not src_is_db2 else (src_schema or ""),
                        )
                    except ValueError as resolve_err:
                        self._log(f"  [X] {resolve_err}", logging.ERROR, {**context, "table": table})
                        err_key = f"error:{table}"
                        self.validation_results[err_key] = {
                            "type": "error",
                            "table": table,
                            "error": str(resolve_err),
                        }
                        def add_resolve_error(tbl=table, err=str(resolve_err), ek=f"error:{table}"):
                            try:
                                item = self.results_tree.insert(
                                    "",
                                    tk.END,
                                    text=str(tbl),
                                    values=("Row count", f"{src_db} vs {dest_db}", "Error", "Error", "Error", err[:200]),
                                    tags=(ek,),
                                )
                                self.all_tree_items.append(item)
                            except Exception:
                                pass
                        self.frame.after(0, add_resolve_error)
                        continue
                    # Prefer resolved source FQN so sample/compare reuse the correct DB2 schema
                    table = f"{schema}.{name}"
                    table_context = {**context, "table": table}
                    if f"{dest_schema}.{dest_name}".lower() != table.lower():
                        self._log(
                            f"  Schema map: source {table} -> dest [{dest_schema}].[{dest_name}]",
                            logging.INFO,
                            table_context,
                        )
                    
                    # Update progress every 10 tables or for first/last
                    if idx % 10 == 0 or idx == 1 or idx == len(tables):
                        self._update_progress(idx, len(tables), f"Validating table {idx}/{len(tables)}: {table}")
                        self._update_status(f"Validating table {idx}/{len(tables)}: {table}", "green")
                    
                    self._log(f"[{idx}/{len(tables)}] Validating table: {table}", logging.INFO, table_context)
                    
                    try:
                        use_exact = self.use_exact_count_var.get()
                        
                        # Build table references based on database type
                        if src_is_db2:
                            src_table_ref = f'"{schema}"."{name}"'
                        elif src_is_mysql:
                            src_table_ref = mysql_table_ref(schema, name)
                        else:
                            src_table_ref = f"[{schema}].[{name}]"
                        
                        dest_table_ref = self._qual_table_ref(
                            dest_schema, dest_name, dest_db_type_l
                        )
                        
                        if use_exact:
                            # EXACT MODE: Use direct COUNT(*) for both databases
                            self._log(f"  Executing COUNT(*) on source: {src_table_ref}", logging.DEBUG, table_context)
                            src_count = self._table_row_count(
                                src_cur,
                                schema,
                                name,
                                src_table_ref,
                                src_db_type_l,
                                use_exact=True,
                            )
                            self._log(f"  Source count: {src_count:,}", logging.INFO, table_context)
                            
                            self._log(f"  Executing COUNT(*) on destination: {dest_table_ref}", logging.DEBUG, table_context)
                            dest_count = self._table_row_count(
                                dest_cur,
                                dest_schema,
                                dest_name,
                                dest_table_ref,
                                dest_db_type_l,
                                use_exact=True,
                            )
                            self._log(f"  Destination count: {dest_count:,}", logging.INFO, table_context)
                            
                            # Compare counts
                            status = "Match OK" if src_count == dest_count else "Mismatch"
                            diff = abs(src_count - dest_count)
                            
                            if src_count == dest_count:
                                self._log(f"  [OK] MATCH: Both have {src_count:,} rows", logging.INFO, table_context)
                            else:
                                self._log(f"  [X] MISMATCH: Difference of {diff:,} rows (Source: {src_count:,}, Dest: {dest_count:,})", 
                                         logging.WARNING, table_context)
                            
                            differences = []
                            if self.sample_rows_var.get() and src_count != dest_count:
                                differences.append(f"Row count difference: {diff}")
                        elif src_is_mysql:
                            self._log(
                                "  Fast check: information_schema.TABLE_ROWS (MySQL family)...",
                                logging.DEBUG,
                                table_context,
                            )
                            src_count = self._mysql_row_count(
                                src_cur,
                                schema,
                                name,
                                src_table_ref,
                                use_exact=False,
                            )
                            dest_count = self._table_row_count(
                                dest_cur,
                                dest_schema,
                                dest_name,
                                dest_table_ref,
                                dest_db_type_l,
                                use_exact=False,
                            )
                            self._log(
                                f"  Source fast count: {src_count:,} | Dest fast count: {dest_count:,}",
                                logging.INFO,
                                table_context,
                            )
                            status = "Match OK" if src_count == dest_count else "Mismatch"
                            diff = abs(src_count - dest_count)
                            differences = (
                                [f"Row count difference: {diff} (enable 'Use exact count' to verify)"]
                                if diff
                                else []
                            )
                        elif src_is_db2:
                            # FAST MODE FOR DB2: Use SYSCAT.TABLES.CARD (cardinality metadata)
                            self._log(f"  Fast check: Querying SYSCAT.TABLES.CARD for row count (source)...", logging.DEBUG, table_context)
                            src_cur.execute("""
                                SELECT CARD FROM SYSCAT.TABLES 
                                WHERE TABSCHEMA = ? AND TABNAME = ?
                            """, (schema, name))
                            result = src_cur.fetchone()
                            src_count_fast = int(result[0]) if result and result[0] is not None and result[0] >= 0 else -1
                            
                            # For destination (SQL Server), use sys.partitions
                            self._log(f"  Fast check: Querying sys.partitions for row count (destination)...", logging.DEBUG, table_context)
                            dest_cur.execute("""
                                SELECT SUM(p.rows) 
                                FROM sys.partitions p 
                                JOIN sys.tables t ON p.object_id = t.object_id
                                JOIN sys.schemas s ON t.schema_id = s.schema_id
                                WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                            """, (dest_schema, dest_name))
                            dest_count_fast = dest_cur.fetchone()[0] or 0
                            
                            # If DB2 CARD is invalid (-1), fall back to COUNT(*)
                            if src_count_fast < 0:
                                self._log(f"  DB2 CARD unavailable, using COUNT(*)...", logging.DEBUG, table_context)
                                src_cur.execute(f"SELECT COUNT(*) FROM {src_table_ref}")
                                src_count = src_cur.fetchone()[0]
                            else:
                                src_count = src_count_fast
                                self._log(f"  Source fast count (CARD): {src_count:,}", logging.INFO, table_context)
                            
                            dest_count = int(dest_count_fast)
                            self._log(f"  Destination fast count: {dest_count:,}", logging.INFO, table_context)
                            
                            # Compare fast counts; exact COUNT(*) only when "Use exact count" is enabled
                            if src_count == dest_count:
                                status = "Match OK"
                                diff = 0
                                differences = []
                                self._log(f"  [OK] MATCH (fast check): Both have {src_count:,} rows", logging.INFO, table_context)
                            else:
                                status = "Mismatch"
                                diff = abs(src_count - dest_count)
                                differences = [f"Row count difference: {diff} (enable 'Use exact count' to verify)"] if diff > 0 else []
                                self._log(f"  [X] MISMATCH (fast check): Source {src_count:,} vs Dest {dest_count:,} rows", logging.WARNING, table_context)
                        else:
                            # FAST CHECK: Use batch counts if available, else sys.partitions per table (SQL Server to SQL Server)
                            if src_counts_batch and dest_counts_batch:
                                dest_batch_key = f"{dest_schema}.{dest_name}"
                                src_count_fast = src_counts_batch.get(table, -1)
                                dest_count_fast = dest_counts_batch.get(dest_batch_key, -1)
                                if src_count_fast < 0:
                                    src_count_fast = 0
                                # Batch path: no per-table DB calls; only log at DEBUG to avoid 175 lines
                                self._log(f"  Source fast count: {src_count_fast:,}", logging.DEBUG, table_context)
                                self._log(f"  Destination fast count: {dest_count_fast:,}", logging.DEBUG, table_context)
                            else:
                                self._log(f"  Fast check: Querying sys.partitions for row count (source)...", logging.DEBUG, table_context)
                                src_cur.execute("""
                                    SELECT SUM(p.rows) 
                                    FROM sys.partitions p 
                                    JOIN sys.tables t ON p.object_id = t.object_id
                                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                                    WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                                """, (schema, name))
                                src_count_fast = src_cur.fetchone()[0] or 0
                                self._log(f"  Source fast count: {src_count_fast:,}", logging.DEBUG, table_context)
                                
                                self._log(f"  Fast check: Querying sys.partitions for row count (destination)...", logging.DEBUG, table_context)
                                dest_cur.execute("""
                                    SELECT SUM(p.rows) 
                                    FROM sys.partitions p 
                                    JOIN sys.tables t ON p.object_id = t.object_id
                                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                                    WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                                """, (dest_schema, dest_name))
                                dest_count_fast = dest_cur.fetchone()[0] or 0
                                self._log(f"  Destination fast count: {dest_count_fast:,}", logging.DEBUG, table_context)
                            
                            # Use fast counts only — exact COUNT(*) runs only when "Use exact count" is checked
                            if src_count_fast == dest_count_fast:
                                src_count = src_count_fast
                                dest_count = dest_count_fast
                                status = "Match OK"
                                diff = 0
                                differences = []
                                self._log(f"  [OK] MATCH (fast check): Both have {src_count:,} rows", logging.INFO, table_context)
                            else:
                                # Report mismatch from sys.partitions; no COUNT(*) unless user enables "Use exact count"
                                src_count = src_count_fast
                                dest_count = dest_count_fast
                                status = "Mismatch"
                                diff = abs(src_count - dest_count)
                                differences = [f"Row count difference: {diff} (from sys.partitions)"] if diff > 0 else []
                                self._log(f"  [X] MISMATCH (fast check): Source {src_count:,} vs Dest {dest_count:,} rows (enable 'Use exact count' to verify)", 
                                         logging.WARNING, table_context)
                        
                        result = {
                            "type": "row_count",
                            "table": table,
                            "src_count": src_count,
                            "dest_count": dest_count,
                            "status": status,
                            "differences": differences
                        }
                        
                        self.validation_results[table] = result
                        
                        db_name = f"{src_db} vs {dest_db}"
                        # Thread-safe treeview update (use strings for reliable display)
                        def add_result(tbl=table, db=db_name, sc=src_count, dc=dest_count, st=status, d=diff, mismatch=(src_count != dest_count)):
                            try:
                                item = self.results_tree.insert("", tk.END, text=str(tbl),
                                                               values=("Row count", str(db), str(sc), str(dc), str(st), f"{d} rows"),
                                                               tags=(tbl,))
                                self.all_tree_items.append(item)
                                if mismatch:
                                    self.results_tree.set(item, "Status", "Mismatch")
                            except Exception as ex:
                                # Log so we don't silently lose results
                                try:
                                    self.validation_log.insert(tk.END, f"  [Warning] Could not add result row for {tbl}: {ex}\n")
                                    self.validation_log.see(tk.END)
                                except Exception:
                                    pass
                        self.frame.after(0, add_result)
                        
                    except Exception as e:
                        error_msg = str(e)
                        error_type = type(e).__name__
                        self._log(f"  [X] ERROR validating {table}: {error_msg}", logging.ERROR, table_context)
                        self._log(f"  Error type: {error_type}", logging.DEBUG, table_context)
                        
                        db_name = f"{src_db} vs {dest_db}"
                        err_key = f"error:{table}"
                        self.validation_results[err_key] = {"type": "error", "table": table, "error": error_msg}
                        # Thread-safe treeview update for errors
                        def add_error(tbl=table, db=db_name, err=error_msg):
                            try:
                                item = self.results_tree.insert("", tk.END, text=str(tbl),
                                                       values=("Row count", str(db), "Error", "Error", "Error", str(err)[:200]),
                                                       tags=(err_key,))
                                self.all_tree_items.append(item)
                            except Exception as ex:
                                try:
                                    self.validation_log.insert(tk.END, f"  [Warning] Could not add error row for {tbl}: {ex}\n")
                                    self.validation_log.see(tk.END)
                                except Exception:
                                    pass
                        self.frame.after(0, add_error)
                
                # Identity reseed check (destination only, when enabled)
                if (
                    not validation_cancelled
                    and self.check_identity_reseed_var.get()
                    and dest_is_sql
                ):
                    try:
                        self._run_identity_reseed_checks(dest_cur, dest_db, context)
                    except Exception as ident_err:
                        self._log(f"Identity reseed check failed: {ident_err}", logging.WARNING, context)
                
                # Close connections
                self._log("Closing database connections...", logging.DEBUG, context)
                src_conn.close()
                dest_conn.close()
                self._log("[OK] Database connections closed", logging.DEBUG, context)
                
                if validation_cancelled:
                    self._log("\nValidation cancelled.", logging.WARNING, context)
                else:
                    self._log("\n[OK] Validation completed!", logging.INFO, context)
                
                # Count successes and failures for stats (include tables that errored and never made it to validation_results)
                success_count = sum(1 for r in self.validation_results.values() if r.get("status") == "Match OK")
                total_count = len(self.validation_results) or len(tables)
                fail_count = total_count - success_count
                processed = sum(
                    1 for r in self.validation_results.values() if r.get("type") == "row_count"
                )
                
                # Thread-safe UI updates
                def on_success(cancelled=validation_cancelled, n_tables=len(tables)):
                    try:
                        self.export_btn.config(state=tk.NORMAL)
                        if cancelled:
                            self._update_progress(
                                processed,
                                max(1, n_tables),
                                f"Cancelled after {processed} table(s)",
                            )
                            self._update_status(
                                f"Validation cancelled ({processed} table(s) done)",
                                "orange",
                            )
                            messagebox.showinfo(
                                "Cancelled",
                                f"Validation was cancelled.\n\n"
                                f"Processed {processed} of {n_tables} table(s). "
                                "Partial results are in the grid.",
                            )
                        else:
                            self._update_progress(
                                len(tables),
                                len(tables),
                                f"Completed: {len(tables)} tables validated",
                            )
                            self._update_status(
                                f"[OK] Validation completed! {len(tables)} tables validated",
                                "darkgreen",
                            )
                            messagebox.showinfo(
                                "Success",
                                f"Data validation completed!\n\n"
                                f"Results: {total_count} tables ({success_count} match, "
                                f"{fail_count} mismatch/error)",
                            )
                        self._update_stats(success_count, fail_count, total_count)
                        # Ensure results tree is visible and scroll to top
                        if hasattr(self, 'results_tree') and self.results_tree.get_children():
                            self.results_tree.see(self.results_tree.get_children()[0])
                    except Exception:
                        pass
                self.frame.after(0, on_success)
                    
            except Exception as e:
                error_str = str(e)
                error_type = type(e).__name__
                self._log(f"\n[X] FATAL ERROR: {error_str}", logging.ERROR, context)
                self._log(f"  Error type: {error_type}", logging.DEBUG, context)
                self._log(f"  Source: {self.src_server_var.get()}/{src_db}", logging.DEBUG, context)
                self._log(f"  Destination: {self.dest_server_var.get()}/{dest_db}", logging.DEBUG, context)
                
                # Check if this is a driver-related error (thread-safe; catch KeyboardInterrupt during dialog)
                def show_error(err=error_str):
                    try:
                        self._update_status(f"[X] Validation failed: {err[:50]}...", "red")
                        if is_driver_missing_error(err):
                            self._handle_driver_missing_error(err)
                        else:
                            messagebox.showerror("Error", f"Validation failed: {err}")
                    except KeyboardInterrupt:
                        pass
                    except Exception:
                        pass
                self.frame.after(0, show_error)
            finally:
                self._set_validation_ui_busy(False)
                
        threading.Thread(target=run_validation, daemon=True).start()
    
    def _handle_driver_missing_error(self, error_str: str):
        """Handle ODBC driver missing error - offer installation."""
        try:
            if not DRIVER_UTILS_AVAILABLE:
                messagebox.showerror("ODBC Driver Not Found", 
                    f"SQL Server ODBC Driver is not installed.\n\n"
                    f"Please install Microsoft ODBC Driver 17 or 18 for SQL Server.\n\n"
                    f"Download from:\n"
                    f"https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server\n\n"
                    f"Error: {error_str}")
                return
            
            # Check current driver status
            driver_ok, driver_name = check_sql_server_odbc_driver()
            
            if driver_ok:
                # Driver exists but there's still an error - might be a different issue
                messagebox.showerror("Connection Error", 
                    f"ODBC Driver is installed ({driver_name}) but connection failed.\n\n"
                    f"This might be a configuration issue.\n\n"
                    f"Error: {error_str}")
                return
            
            # Offer to install driver
            response = messagebox.askyesnocancel(
                "ODBC Driver Not Found",
                "SQL Server ODBC Driver is not installed on this machine.\n\n"
                "This driver is required for database connections.\n\n"
                "Would you like to install it now?\n\n"
                "Yes: Install automatically (requires admin rights)\n"
                "No: Show manual installation instructions\n"
                "Cancel: Close this dialog"
            )
            
            if response is True:
                # Yes - Try automatic installation
                self._install_odbc_driver()
            elif response is False:
                # No - Show manual instructions
                self._show_manual_install_instructions()
        except KeyboardInterrupt:
            pass
        except Exception:
            pass
    
    def _install_odbc_driver(self):
        """Install ODBC driver with progress dialog."""
        progress_win = tk.Toplevel(self.frame)
        progress_win.title("Installing ODBC Driver")
        progress_win.geometry("400x150")
        progress_win.resizable(False, False)
        progress_win.transient(self.frame.winfo_toplevel())
        progress_win.grab_set()
        
        progress_win.update_idletasks()
        parent = self.frame.winfo_toplevel()
        x = parent.winfo_x() + (parent.winfo_width() // 2) - 200
        y = parent.winfo_y() + (parent.winfo_height() // 2) - 75
        progress_win.geometry(f"+{x}+{y}")
        
        tk.Label(progress_win, text="Installing ODBC Driver 18 for SQL Server...", 
                 font=("Segoe UI", 10)).pack(pady=20)
        tk.Label(progress_win, text="This may take a few minutes.\nA UAC prompt may appear.", 
                 font=("Segoe UI", 9)).pack()
        
        progress = ttk.Progressbar(progress_win, mode='indeterminate', length=300)
        progress.pack(pady=20)
        progress.start(10)
        
        def run_install():
            try:
                success, message = install_odbc_via_powershell()
                self.frame.after(0, lambda: self._finish_driver_install(progress_win, success, message))
            except Exception as e:
                self.frame.after(0, lambda: self._finish_driver_install(progress_win, False, str(e)))
        
        threading.Thread(target=run_install, daemon=True).start()
    
    def _finish_driver_install(self, progress_win, success, message):
        """Finish driver installation and show result."""
        try:
            progress_win.destroy()
        except:
            pass
        
        if success:
            driver_ok, driver_name = check_sql_server_odbc_driver()
            if driver_ok:
                messagebox.showinfo("Success", 
                    f"ODBC Driver installed successfully!\n\n"
                    f"Driver: {driver_name}\n\n"
                    f"You can now retry the validation.")
                self.validation_log.insert(tk.END, f"\n[OK] ODBC Driver installed: {driver_name}\n")
            else:
                messagebox.showinfo("Installation Complete", 
                    message + "\n\nPlease restart the application to use the new driver.")
        else:
            messagebox.showerror("Installation Failed", 
                f"Failed to install ODBC Driver:\n\n{message}\n\n"
                "Please try manual installation.")
            self._show_manual_install_instructions()
    
    def _show_manual_install_instructions(self):
        """Show manual installation instructions for ODBC driver."""
        if DRIVER_UTILS_AVAILABLE:
            instructions = get_manual_install_instructions()
        else:
            is_64bit = sys.maxsize > 2**32
            arch = "64-bit" if is_64bit else "32-bit"
            instructions = f"""
ODBC Driver Installation Instructions
=====================================

Your Python installation is {arch}, so you need the matching ODBC driver.

Option 1: Download from Microsoft
---------------------------------
1. Go to: https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server
2. Download "ODBC Driver 18 for SQL Server" ({arch})
3. Run the installer and follow the prompts
4. Restart this application

Option 2: Using winget (Windows 11/10)
--------------------------------------
Open Command Prompt as Administrator and run:
    winget install Microsoft.msodbcsql18

After installation, restart this application.
"""
        
        dialog = tk.Toplevel(self.frame)
        dialog.title("ODBC Driver Installation Instructions")
        dialog.geometry("600x400")
        dialog.transient(self.frame.winfo_toplevel())
        
        text = tk.Text(dialog, wrap=tk.WORD, font=("Consolas", 10))
        text.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
        text.insert(tk.END, instructions)
        text.config(state=tk.DISABLED)
        
        tk.Button(dialog, text="Close", command=dialog.destroy).pack(pady=10)
        
    def _export_report(self):
        """Export validation report to Excel."""
        if not self.validation_results and len(self.results_tree.get_children()) == 0:
            messagebox.showwarning("Warning", "No validation results to export!")
            return
            
        filename = filedialog.asksaveasfilename(
            defaultextension=".xlsx",
            filetypes=[("Excel files", "*.xlsx"), ("JSON files", "*.json"), ("All files", "*.*")]
        )
        
        if not filename:
            return
            
        try:
            import pandas as pd
            
            # Collect data from treeview (columns: Type, DB, Source, Destination, Status, Differences)
            data = []
            for item in self.results_tree.get_children():
                values = self.results_tree.item(item)
                table = values['text']
                cols = values['values']
                # cols: Type, DB, Source, Destination, Status, Differences
                if len(cols) >= 6:
                    data.append({
                        "Type": cols[0] or "",
                        "Database": cols[1] or f"{self.src_db_var.get()} vs {self.dest_db_var.get()}",
                        "Table": table,
                        "Source Rows": cols[2] if len(cols) > 2 else "",
                        "Destination Rows": cols[3] if len(cols) > 3 else "",
                        "Status": cols[4] if len(cols) > 4 else "",
                        "Differences": cols[5] if len(cols) > 5 else ""
                    })
                elif len(cols) >= 5:
                    data.append({
                        "Type": "",
                        "Database": cols[0] or f"{self.src_db_var.get()} vs {self.dest_db_var.get()}",
                        "Table": table,
                        "Source Rows": cols[1] if len(cols) > 1 else "",
                        "Destination Rows": cols[2] if len(cols) > 2 else "",
                        "Status": cols[3] if len(cols) > 3 else "",
                        "Differences": cols[4] if len(cols) > 4 else ""
                    })
                elif len(cols) > 0:
                    data.append({
                        "Type": "",
                        "Database": cols[0] if len(cols) > 0 else f"{self.src_db_var.get()} vs {self.dest_db_var.get()}",
                        "Table": table,
                        "Source Rows": cols[1] if len(cols) > 1 else "",
                        "Destination Rows": cols[2] if len(cols) > 2 else "",
                        "Status": cols[3] if len(cols) > 3 else "",
                        "Differences": cols[4] if len(cols) > 4 else ""
                    })
            
            if filename.endswith('.xlsx'):
                # Export to Excel
                df = pd.DataFrame(data)
                df.to_excel(filename, index=False, sheet_name="Validation Results")
                messagebox.showinfo("Success", f"Report exported to Excel:\n{filename}")
            else:
                # Export to JSON
                report = {
                    "timestamp": datetime.now().isoformat(),
                    "source": {
                        "server": self.src_server_var.get(),
                        "database": self.src_db_var.get()
                    },
                    "destination": {
                        "server": self.dest_server_var.get(),
                        "database": self.dest_db_var.get()
                    },
                    "results": data
                }
                
                with open(filename, 'w') as f:
                    json.dump(report, f, indent=2)
                    
                messagebox.showinfo("Success", f"Report exported to JSON:\n{filename}")
        except Exception as e:
            messagebox.showerror("Error", f"Failed to export report: {str(e)}")
            
    def _sort_treeview(self, col):
        """Sort treeview by column."""
        # Get all items with their values
        items = []
        for item in self.results_tree.get_children(''):
            if col == "#0":
                # For tree column, use the text
                val = self.results_tree.item(item, "text")
            else:
                # For other columns, use the column value
                val = self.results_tree.set(item, col)
            items.append((val, item))
        
        # Determine sort direction
        reverse = self.treeview_sort_reverse.get(col, False)
        self.treeview_sort_reverse[col] = not reverse
        
        # Sort items
        try:
            # Try numeric sort first (for numeric columns)
            items.sort(key=lambda t: int(str(t[0])) if str(t[0]).isdigit() else (float(str(t[0])) if str(t[0]).replace('.', '').replace('-', '').isdigit() else float('inf')), reverse=reverse)
        except:
            # Fall back to string sort
            items.sort(key=lambda t: str(t[0]).lower() if t[0] else "", reverse=reverse)
        
        # Rearrange items
        for index, (val, item) in enumerate(items):
            self.results_tree.move(item, '', index)
            
    def _download_template(self, template_type: str):
        """Download sample Excel template."""
        try:
            file_path = create_sample_excel(template_type)
            if file_path:
                messagebox.showinfo("Success", f"Template saved to:\n{file_path}")
        except Exception as e:
            messagebox.showerror("Error", f"Failed to create template: {str(e)}")
            
    def _upload_excel(self):
        """Upload Excel file for bulk validation."""
        file_path = filedialog.askopenfilename(
            title="Select Excel File",
            filetypes=[("Excel files", "*.xlsx *.xls"), ("All files", "*.*")]
        )
        if not file_path:
            self._log("Excel file selection cancelled", logging.DEBUG, {"process": "ExcelUpload"})
            return
            
        try:
            self._log(f"Reading Excel file: {Path(file_path).name}", logging.INFO, {"process": "ExcelUpload"})
            configs = read_excel_file(
                file_path,
                required_columns=["src_server", "src_db", "dest_server", "dest_db"],
                default_user=self.src_user_var.get() or None
            )
            
            self._log(f"Successfully parsed {len(configs)} configuration(s) from Excel", logging.INFO, {"process": "ExcelUpload"})
            for idx, cfg in enumerate(configs, 1):
                self._log(f"  Config #{idx}: {cfg.get('src_db')} -> {cfg.get('dest_db')}", logging.DEBUG, 
                         {"process": "ExcelUpload", "config_idx": idx, "db": f"{cfg.get('src_db')}->{cfg.get('dest_db')}"})
            
            self.excel_configs = configs
            self.excel_file_var.set(f"Loaded {len(configs)} configuration(s) from {Path(file_path).name}")
            self.bulk_validate_btn.config(state=tk.NORMAL)
            messagebox.showinfo("Success", f"Loaded {len(configs)} configuration(s) from Excel file!")
        except Exception as e:
            self._log(f"Failed to read Excel file: {str(e)}", logging.ERROR, {"process": "ExcelUpload"})
            messagebox.showerror("Error", f"Failed to read Excel file: {str(e)}")
            
    def _start_bulk_validation(self):
        """Start bulk validation from Excel configurations."""
        if not self.excel_configs:
            messagebox.showwarning("Warning", "No configurations loaded! Please upload an Excel file first.")
            return
            
        self._validation_cancel.clear()
        self._set_validation_ui_busy(True)
        self.results_tree.delete(*self.results_tree.get_children())
        self.all_tree_items = []  # Clear filter items list
        self.validation_log.delete("1.0", tk.END)
        self._reset_progress()
        self._log(f"Starting bulk validation for {len(self.excel_configs)} configuration(s)...")
        self.validation_results = {}
        self._bulk_connection_map = {}

        total_configs = len(self.excel_configs)
        self._update_status("Starting bulk validation...", "blue")
        self._update_progress(0, total_configs, f"Initializing... (0/{total_configs})")
        
        def run_bulk():
            total_success = 0
            total_fail = 0
            
            self._log(f"Bulk validation thread started", logging.DEBUG, {"process": "BulkValidation"})
            
            bulk_cancelled = False
            for idx, cfg in enumerate(self.excel_configs, 1):
                if self._validation_cancel.is_set():
                    bulk_cancelled = True
                    self._log(
                        "Bulk validation cancelled by user.",
                        logging.WARNING,
                        {"process": "BulkValidation"},
                    )
                    break
                src_db = cfg.get('src_db') or "Source"
                dest_db = cfg.get('dest_db') or "Destination"
                context = {"config_idx": idx, "db": f"{src_db}->{dest_db}", "process": "BulkValidation"}
                
                self._log(f"\n{'='*60}", logging.INFO, context)
                self._log(f"Processing configuration #{idx}/{len(self.excel_configs)}", logging.INFO, context)
                self._log(f"  Source: {cfg.get('src_server')}/{src_db}", logging.INFO, context)
                self._log(f"  Destination: {cfg.get('dest_server')}/{dest_db}", logging.INFO, context)
                self._log(f"  Source Auth: {cfg.get('src_auth', self.src_auth_var.get())}", logging.DEBUG, context)
                self._log(f"  Dest Auth: {cfg.get('dest_auth', self.dest_auth_var.get())}", logging.DEBUG, context)
                
                # Update status UI
                self._update_status(f"Processing Config #{idx}/{total_configs}: {src_db} -> {dest_db}", "blue")
                self._update_progress(idx - 1, total_configs, f"Config {idx}/{total_configs}: {src_db} -> {dest_db}")
                
                try:
                    # Build connection strings
                    self._log("Building source connection string...", logging.DEBUG, context)
                    src_conn_str = self._get_connection_string(
                        cfg.get("src_server"),
                        cfg.get("src_db"),
                        cfg.get("src_auth", self.src_auth_var.get()),
                        cfg.get("src_user", cfg.get("user", self.src_user_var.get())),
                        cfg.get("src_password", self.src_password_var.get())
                    )
                    self._log(f"Source connection string built (server: {cfg.get('src_server')})", logging.DEBUG, context)
                    
                    self._log("Building destination connection string...", logging.DEBUG, context)
                    dest_conn_str = self._get_connection_string(
                        cfg.get("dest_server"),
                        cfg.get("dest_db"),
                        cfg.get("dest_auth", self.dest_auth_var.get()),
                        cfg.get("dest_user", cfg.get("user", self.dest_user_var.get())),
                        cfg.get("dest_password", self.dest_password_var.get())
                    )
                    self._log(f"Destination connection string built (server: {cfg.get('dest_server')})", logging.DEBUG, context)
                    
                    # Infer db_type and port from server when not in Excel (Azure SQL -> sqlserver:1433)
                    src_db_type, src_port = self._infer_db_type_and_port(cfg, cfg.get("src_server"), "src")
                    dest_db_type, dest_port = self._infer_db_type_and_port(cfg, cfg.get("dest_server"), "dest")
                    self._log(f"Source: db_type={src_db_type}, port={src_port}; Dest: db_type={dest_db_type}, port={dest_port}", logging.DEBUG, context)

                    # Resolve source password: Excel (src_password or generic password) then UI
                    src_auth = (cfg.get("src_auth", self.src_auth_var.get()) or self.src_auth_var.get()) or ""
                    dest_auth = (cfg.get("dest_auth", self.dest_auth_var.get()) or self.dest_auth_var.get()) or ""
                    src_user = cfg.get("src_user", cfg.get("user", self.src_user_var.get())) or self.src_user_var.get()
                    dest_user = cfg.get("dest_user", cfg.get("user", self.dest_user_var.get())) or self.dest_user_var.get()
                    src_password = cfg.get("src_password") or cfg.get("password") or self.src_password_var.get()
                    if (src_auth or "").lower() in ("sql", "entra_password") and not (src_password and str(src_password).strip()):
                        self._log(
                            "Source uses SQL/auth password but no password found in Excel or UI; login may fail. Add a 'Source Password' (or 'Password') column with values.",
                            logging.WARNING,
                            context,
                        )
                    src_password = (src_password and str(src_password).strip()) or None

                    # Store connection info for this config so detail/sample comparison can reconnect (bulk mode)
                    dest_password = cfg.get("dest_password") or cfg.get("password") or self.dest_password_var.get()
                    dest_password = (dest_password and str(dest_password).strip()) or None
                    self._bulk_connection_map[src_db] = {
                        "src_server": cfg.get("src_server"),
                        "src_db": cfg.get("src_db"),
                        "src_auth": src_auth,
                        "src_user": src_user,
                        "src_password": src_password,
                        "src_db_type": src_db_type,
                        "src_port": src_port,
                        "dest_server": cfg.get("dest_server"),
                        "dest_db": cfg.get("dest_db"),
                        "dest_auth": dest_auth,
                        "dest_user": dest_user,
                        "dest_password": dest_password,
                        "dest_db_type": dest_db_type,
                        "dest_port": dest_port,
                    }

                    # Connect to databases (use UI user when Excel user empty so bulk MFA reuses same session)
                    self._update_status(f"Connecting to {src_db}...", "orange")
                    self._log("Connecting to source database...", logging.INFO, context)
                    src_conn = connect_to_any_database(
                        server=cfg.get("src_server"),
                        database=cfg.get("src_db"),
                        auth=src_auth,
                        user=src_user,
                        password=src_password,
                        db_type=src_db_type,
                        port=src_port,
                        timeout=30
                    )
                    self._log(f"[OK] Connected to source database: {src_db}", logging.INFO, context)

                    self._update_status(f"Connecting to {dest_db}...", "orange")
                    self._log("Connecting to destination database...", logging.INFO, context)
                    dest_conn = connect_to_any_database(
                        server=cfg.get("dest_server"),
                        database=cfg.get("dest_db"),
                        auth=dest_auth,
                        user=dest_user,
                        password=cfg.get("dest_password", self.dest_password_var.get()) or None,
                        db_type=dest_db_type,
                        port=dest_port,
                        timeout=30
                    )
                    self._log(f"[OK] Connected to destination database: {dest_db}", logging.INFO, context)
                    
                    src_cur = src_conn.cursor()
                    dest_cur = dest_conn.cursor()
                    
                    # Get table list
                    table_name = cfg.get("table_name", "").strip() or self.table_name_var.get().strip()
                    src_is_db2 = src_db_type.lower() == "db2"
                    src_is_mysql = is_mysql_db_type(src_db_type)
                    if src_is_db2:
                        src_schema_cfg = cfg.get("src_schema", self.src_schema_var.get()).strip().upper() or None
                    elif src_is_mysql:
                        sch = (cfg.get("src_schema") or self.src_schema_var.get() or "").strip()
                        src_schema_cfg = sch or None
                    else:
                        src_schema_cfg = None
                    
                    if table_name:
                        self._log(f"Using specified table: {table_name}", logging.INFO, context)
                        tables = [table_name]
                    else:
                        self._log("Querying source database for table list...", logging.INFO, context)
                        
                        if src_is_db2:
                            if src_schema_cfg:
                                src_cur.execute("""
                                    SELECT TABSCHEMA, TABNAME
                                    FROM SYSCAT.TABLES
                                    WHERE TYPE = 'T' AND TABSCHEMA = ?
                                    ORDER BY TABSCHEMA, TABNAME
                                """, (src_schema_cfg,))
                            else:
                                src_cur.execute("""
                                    SELECT TABSCHEMA, TABNAME
                                    FROM SYSCAT.TABLES
                                    WHERE TYPE = 'T' AND TABSCHEMA NOT LIKE 'SYS%'
                                    ORDER BY TABSCHEMA, TABNAME
                                """)
                            tables = [f"{str(row[0]).strip()}.{str(row[1]).strip()}" for row in src_cur.fetchall()]
                        elif src_is_mysql:
                            tables = [
                                f"{s}.{t}"
                                for s, t in fetch_tables_generic(src_cur, src_db_type.lower(), src_schema_cfg)
                            ]
                        else:
                            src_cur.execute("""
                                SELECT TABLE_SCHEMA, TABLE_NAME
                                FROM INFORMATION_SCHEMA.TABLES
                                WHERE TABLE_TYPE = 'BASE TABLE'
                                ORDER BY TABLE_SCHEMA, TABLE_NAME
                            """)
                            tables = [f"{str(row[0]).strip()}.{str(row[1]).strip()}" for row in src_cur.fetchall()]
                        self._log(f"Found {len(tables)} table(s) in source database", logging.INFO, context)
                        for i, tbl in enumerate(tables[:10], 1):  # Log first 10
                            self._log(f"  Table {i}: {tbl}", logging.DEBUG, context)
                        if len(tables) > 10:
                            self._log(f"  ... and {len(tables) - 10} more tables", logging.DEBUG, context)
                    
                    # Validate each table
                    self._update_status(f"Validating {len(tables)} table(s) in {src_db}...", "green")
                    self._log(f"Starting validation of {len(tables)} table(s)...", logging.INFO, context)
                    validated_count = 0
                    error_count = 0
                    
                    for table_idx, table in enumerate(tables, 1):
                        if self._validation_cancel.is_set():
                            bulk_cancelled = True
                            self._log(
                                "Bulk validation cancelled by user.",
                                logging.WARNING,
                                context,
                            )
                            break
                        try:
                            schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                                table,
                                src_is_db2=src_is_db2,
                                src_db_type=src_db_type.lower(),
                                default_src_schema=(src_schema_cfg or "") if src_schema_cfg else "",
                            )
                        except ValueError as resolve_err:
                            error_count += 1
                            self._log(f"  [X] {resolve_err}", logging.ERROR, {**context, "table": table})
                            err_key = f"error:{src_db}.{table}"
                            self.validation_results[err_key] = {
                                "type": "error",
                                "table": table,
                                "error": str(resolve_err),
                            }
                            continue
                        table = f"{schema}.{name}"
                        table_context = {**context, "table": table}
                        
                        # Update status for each table
                        if table_idx % 10 == 0 or table_idx == 1:  # Update every 10 tables or first one
                            self._update_status(f"Validating table {table_idx}/{len(tables)}: {table}", "green")
                        
                        self._log(f"[{table_idx}/{len(tables)}] Validating table: {table}", logging.INFO, table_context)
                        
                        try:
                            use_exact = self.use_exact_count_var.get()
                            
                            # Build table references based on database type
                            if src_is_db2:
                                src_table_ref = f'"{schema}"."{name}"'
                            elif src_is_mysql:
                                src_table_ref = mysql_table_ref(schema, name)
                            else:
                                src_table_ref = f"[{schema}].[{name}]"
                            
                            dest_db_type_bulk = (dest_db_type or "sqlserver").strip().lower()
                            dest_table_ref = self._qual_table_ref(
                                dest_schema, dest_name, dest_db_type_bulk
                            )
                            
                            if use_exact:
                                self._log(f"  Executing COUNT(*) on source: {src_table_ref}", logging.DEBUG, table_context)
                                src_count = self._table_row_count(
                                    src_cur,
                                    schema,
                                    name,
                                    src_table_ref,
                                    src_db_type,
                                    use_exact=True,
                                )
                                self._log(f"  Source row count: {src_count:,}", logging.INFO, table_context)
                                
                                self._log(f"  Executing COUNT(*) on destination: {dest_table_ref}", logging.DEBUG, table_context)
                                dest_count = self._table_row_count(
                                    dest_cur,
                                    dest_schema,
                                    dest_name,
                                    dest_table_ref,
                                    dest_db_type_bulk,
                                    use_exact=True,
                                )
                                self._log(f"  Destination row count: {dest_count:,}", logging.INFO, table_context)
                            elif src_is_mysql:
                                src_count = self._mysql_row_count(
                                    src_cur,
                                    schema,
                                    name,
                                    src_table_ref,
                                    use_exact=False,
                                )
                                dest_count = self._table_row_count(
                                    dest_cur,
                                    dest_schema,
                                    dest_name,
                                    dest_table_ref,
                                    dest_db_type_bulk,
                                    use_exact=False,
                                )
                                self._log(
                                    f"  Fast counts: Source={src_count:,}, Dest={dest_count:,}",
                                    logging.INFO,
                                    table_context,
                                )
                            elif src_is_db2:
                                # FAST MODE FOR DB2: Use SYSCAT.TABLES.CARD
                                src_cur.execute("""
                                    SELECT CARD FROM SYSCAT.TABLES 
                                    WHERE TABSCHEMA = ? AND TABNAME = ?
                                """, (schema, name))
                                result = src_cur.fetchone()
                                src_count = int(result[0]) if result and result[0] is not None and result[0] >= 0 else -1
                                
                                # Destination uses sys.partitions
                                dest_cur.execute("""
                                    SELECT SUM(p.rows) 
                                    FROM sys.partitions p 
                                    JOIN sys.tables t ON p.object_id = t.object_id
                                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                                    WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                                """, (dest_schema, dest_name))
                                dest_count = int(dest_cur.fetchone()[0] or 0)
                                
                                # If DB2 CARD unavailable, fall back to COUNT(*)
                                if src_count < 0:
                                    src_cur.execute(f"SELECT COUNT(*) FROM {src_table_ref}")
                                    src_count = src_cur.fetchone()[0]
                                
                                self._log(f"  Fast counts: Source={src_count:,}, Dest={dest_count:,}", logging.INFO, table_context)
                            elif not src_is_mysql:
                                self._log(f"  Fast check: Querying sys.partitions for row count (source)...", logging.DEBUG, table_context)
                                src_cur.execute("""
                                    SELECT SUM(p.rows) 
                                    FROM sys.partitions p 
                                    JOIN sys.tables t ON p.object_id = t.object_id
                                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                                    WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                                """, (schema, name))
                                src_count_fast = src_cur.fetchone()[0] or 0
                                self._log(f"  Source fast count: {src_count_fast:,}", logging.DEBUG, table_context)
                                
                                self._log(f"  Fast check: Querying sys.partitions for row count (destination)...", logging.DEBUG, table_context)
                                dest_cur.execute("""
                                    SELECT SUM(p.rows) 
                                    FROM sys.partitions p 
                                    JOIN sys.tables t ON p.object_id = t.object_id
                                    JOIN sys.schemas s ON t.schema_id = s.schema_id
                                    WHERE s.name = ? AND t.name = ? AND p.index_id IN (0,1)
                                """, (dest_schema, dest_name))
                                dest_count_fast = dest_cur.fetchone()[0] or 0
                                self._log(f"  Destination fast count: {dest_count_fast:,}", logging.DEBUG, table_context)
                                
                                # If fast counts match, use them; otherwise verify with exact count
                                if src_count_fast == dest_count_fast:
                                    src_count = src_count_fast
                                    dest_count = dest_count_fast
                                    self._log(f"  Fast check match: {src_count:,} rows", logging.INFO, table_context)
                                else:
                                    # Verify with exact COUNT(*)
                                    self._log(f"  [WARN] Fast check mismatch, verifying with exact COUNT(*)...", logging.WARNING, table_context)
                                    src_cur.execute(f"SELECT COUNT(*) FROM {src_table_ref}")
                                    src_count = src_cur.fetchone()[0]
                                    dest_cur.execute(f"SELECT COUNT(*) FROM {dest_table_ref}")
                                    dest_count = dest_cur.fetchone()[0]
                                    self._log(f"  Source exact count: {src_count:,}, Dest exact count: {dest_count:,}", logging.INFO, table_context)
                            
                            # Compare
                            status = "Match OK" if src_count == dest_count else "Mismatch"
                            diff = abs(src_count - dest_count)
                            
                            if src_count == dest_count:
                                self._log(f"  [OK] MATCH: Both databases have {src_count:,} rows", logging.INFO, table_context)
                            else:
                                self._log(f"  [X] MISMATCH: Difference of {diff:,} rows (Source: {src_count:,}, Dest: {dest_count:,})", 
                                         logging.WARNING, table_context)
                            
                            result_key = f"{cfg.get('src_db')}.{table}"
                            result = {
                                "type": "row_count",
                                "table": table,
                                "src_count": src_count,
                                "dest_count": dest_count,
                                "status": status,
                                "differences": [f"Row count difference: {diff}"]
                            }
                            self.validation_results[result_key] = result
                            db_name = f"{src_db} vs {dest_db}"
                            def add_result(tbl=table, db=db_name, sc=src_count, dc=dest_count, st=status, d=diff):
                                try:
                                    item = self.results_tree.insert("", tk.END, text=tbl,
                                                                   values=("Row count", db, str(sc), str(dc), st, f"{d} rows"),
                                                                   tags=(result_key,))
                                    self.all_tree_items.append(item)
                                except Exception:
                                    pass
                            self.frame.after(0, add_result)
                            validated_count += 1
                            
                        except Exception as e:
                            error_count += 1
                            error_msg = str(e)
                            self._log(f"  [X] ERROR validating {table}: {error_msg}", logging.ERROR, table_context)
                            self._log(f"  Error type: {type(e).__name__}", logging.DEBUG, table_context)
                            
                            db_name = f"{src_db} vs {dest_db}"
                            err_key = f"error:{cfg.get('src_db')}.{table}"
                            self.validation_results[err_key] = {"type": "error", "table": table, "error": error_msg}
                            def add_error(tbl=table, db=db_name, err=error_msg):
                                try:
                                    item = self.results_tree.insert("", tk.END, text=tbl,
                                                           values=("Row count", db, "Error", "Error", "Error", err[:200]),
                                                           tags=(err_key,))
                                    self.all_tree_items.append(item)
                                except Exception:
                                    pass
                            self.frame.after(0, add_error)
                    
                    # Close connections
                    self._log("Closing database connections...", logging.DEBUG, context)
                    src_conn.close()
                    dest_conn.close()
                    self._log("[OK] Database connections closed", logging.DEBUG, context)

                    if bulk_cancelled:
                        break
                    
                    total_success += 1
                    self._log(f"[OK] Configuration #{idx} completed: {validated_count} tables validated, {error_count} errors", 
                             logging.INFO, context)
                    self._update_status(f"[OK] Config #{idx} completed: {validated_count} tables validated", "darkgreen")
                    self._update_stats(total_success, total_fail, total_configs)
                    
                except Exception as e:
                    error_str = str(e)
                    error_type = type(e).__name__
                    self._log(f"[X] FATAL ERROR in configuration #{idx}: {error_str}", logging.ERROR, context)
                    self._log(f"  Error type: {error_type}", logging.DEBUG, context)
                    self._log(f"  Source: {cfg.get('src_server')}/{cfg.get('src_db')}", logging.DEBUG, context)
                    self._log(f"  Destination: {cfg.get('dest_server')}/{cfg.get('dest_db')}", logging.DEBUG, context)
                    total_fail += 1
                    self._update_status(f"[X] Config #{idx} failed: {error_str[:50]}...", "red")
                    self._update_stats(total_success, total_fail, total_configs)
                    
                    # Check if this is a driver error - only show once (wrap so KeyboardInterrupt doesn't crash app)
                    if is_driver_missing_error(error_str) and total_fail == 1:
                        def _show_driver_error(err=error_str):
                            try:
                                self._handle_driver_missing_error(err)
                            except KeyboardInterrupt:
                                pass
                            except Exception:
                                pass
                        self.frame.after(0, _show_driver_error)
                    
            self._log(f"\n{'='*60}")
            if bulk_cancelled:
                self._log(
                    f"Bulk validation cancelled: {total_success} config(s) succeeded before stop",
                    logging.WARNING,
                )
            else:
                self._log(
                    f"Bulk validation completed: {total_success} succeeded, {total_fail} failed"
                )
            
            # Thread-safe final UI updates
            def finalize(
                success=total_success,
                fail=total_fail,
                total=total_configs,
                cancelled=bulk_cancelled,
            ):
                try:
                    self.export_btn.config(state=tk.NORMAL)
                    if cancelled:
                        self._update_progress(
                            success + fail,
                            max(1, total),
                            "Bulk validation cancelled",
                        )
                        self._update_status("Bulk validation cancelled", "orange")
                        messagebox.showinfo(
                            "Cancelled",
                            "Bulk validation was cancelled.\n\n"
                            f"Completed {success} configuration(s) before stop. "
                            "Partial results are in the grid.",
                        )
                    else:
                        self._update_progress(
                            total,
                            total,
                            f"Completed: {success} succeeded, {fail} failed",
                        )
                        if fail == 0:
                            self._update_status(
                                f"[OK] All {success} configurations completed successfully!",
                                "darkgreen",
                            )
                        else:
                            self._update_status(
                                f"Completed: {success} succeeded, {fail} failed",
                                "orange",
                            )
                        messagebox.showinfo(
                            "Bulk Validation Complete",
                            f"Completed: {success} succeeded, {fail} failed",
                        )
                    self._update_stats(success, fail, total)
                except Exception:
                    pass

            self.frame.after(0, finalize)
            self._set_validation_ui_busy(False)
            
        threading.Thread(target=run_bulk, daemon=True).start()
        
    def _filter_results(self):
        """Filter treeview results by status and search term."""
        status_filter = self.status_filter_var.get()
        search_term = self.search_var.get().lower()
        
        # Show/hide items based on filter
        for item in self.all_tree_items:
            try:
                values = self.results_tree.item(item)
                status = self.results_tree.set(item, "Status")
                table = values['text']
                db_name = self.results_tree.set(item, "DB")
                
                # Check status filter (exact match so "Mismatch" doesn't match "Error")
                status_match = (status_filter == "All" or status == status_filter)
                
                # Check search filter (include Type column)
                type_val = self.results_tree.set(item, "Type")
                search_match = (not search_term or 
                               search_term in table.lower() or 
                               search_term in db_name.lower() or
                               search_term in status.lower() or
                               search_term in (type_val or "").lower())
                
                # Show or hide item
                if status_match and search_match:
                    try:
                        self.results_tree.reattach(item, "", 0)  # Show item
                    except:
                        pass  # Item already attached
                else:
                    try:
                        self.results_tree.detach(item)  # Hide item
                    except:
                        pass  # Item already detached
            except:
                pass  # Item might have been deleted
                
    def _clear_filter(self):
        """Clear all filters and show all results."""
        self.status_filter_var.set("All")
        self.search_var.set("")
        
        # Re-attach all items
        for item in self.all_tree_items:
            try:
                self.results_tree.reattach(item, "", 0)
            except:
                pass

    def _validation_connection_info(self, result_key: str) -> dict:
        key = (result_key or "").strip()
        if key.startswith("error:"):
            key = key.split(":", 1)[-1]
        if "." in key:
            src_db_key = key.split(".", 1)[0]
            bulk = getattr(self, "_bulk_connection_map", None) or {}
            if src_db_key in bulk:
                return bulk[src_db_key]
        return {
            "src_server": self.src_server_var.get(),
            "src_db": self.src_db_var.get(),
            "src_auth": self.src_auth_var.get(),
            "src_user": self.src_user_var.get(),
            "src_password": self.src_password_var.get(),
            "src_db_type": self.src_db_type_var.get(),
            "src_port": self.src_port_var.get(),
            "dest_server": self.dest_server_var.get(),
            "dest_db": self.dest_db_var.get(),
            "dest_auth": self.dest_auth_var.get(),
            "dest_user": self.dest_user_var.get(),
            "dest_password": self.dest_password_var.get(),
            "dest_db_type": self.dest_db_type_var.get(),
            "dest_port": self.dest_port_var.get(),
        }

    def _table_remigration_mode(self, info: dict) -> Optional[str]:
        """Return 'mysql' or 'db2' when re-migrate is supported, else None."""
        src_t = info.get("src_db_type", "")
        dest_t = info.get("dest_db_type", "")
        if is_mysql_db_type(src_t) and is_mysql_db_type(dest_t):
            return "mysql"
        if is_db2_db_type(src_t) and is_sqlserver_db_type(dest_t):
            return "db2"
        return None

    def _mysql_endpoint_from_validation_info(self, info: dict, *, role: str) -> MysqlEndpoint:
        p = "src_" if role == "src" else "dest_"
        host = (info.get(f"{p}server") or "").strip()
        port_raw = info.get(f"{p}port") or default_port_for_db_type(info.get(f"{p}db_type", "mysql"))
        try:
            port = int(str(port_raw).strip())
        except ValueError:
            port = default_port_for_db_type(info.get(f"{p}db_type", "mysql"))
        use_ssl = "mysql.database.azure.com" in host.lower()
        return MysqlEndpoint(
            host=host,
            port=port,
            user=(info.get(f"{p}user") or "").strip(),
            password=info.get(f"{p}password") or "",
            database=(info.get(f"{p}db") or "").strip(),
            use_ssl=use_ssl,
            auth=(info.get(f"{p}auth") or "sql").strip().lower(),
        )

    def _result_needs_remigration(self, result: dict) -> bool:
        kind = result.get("type")
        if kind == "row_count":
            st = (result.get("status") or "").strip()
            if st in ("Mismatch", "Error"):
                return True
            try:
                return int(result.get("src_count") or 0) != int(result.get("dest_count") or 0)
            except (TypeError, ValueError):
                return st != "Match OK"
        if kind == "row_by_row":
            return (result.get("status") or "").strip() != "Match OK"
        return False

    def _add_remigrate_table_button(self, parent: ttk.Frame, result_key: str, result: dict) -> None:
        if not self._result_needs_remigration(result):
            return
        info = self._validation_connection_info(result_key)
        mode = self._table_remigration_mode(info)
        if not mode:
            tk.Label(
                parent,
                text="Re-migrate: MySQL/MariaDB both sides, or DB2 source with SQL Server/Azure SQL destination.",
                font=("Arial", 8),
                fg="gray",
                wraplength=480,
            ).pack(anchor=tk.W, pady=(4, 0))
            return
        ttk.Button(
            parent,
            text="Re-migrate this table",
            command=lambda rk=result_key, r=result: self._remigrate_table(rk, r),
        ).pack(anchor=tk.W, pady=(4, 0))
        hint = (
            "Or double-click the row in the grid. Truncates dest, disables FKs/triggers, reloads via JDBC insert."
            if mode == "db2"
            else "Or double-click the row in the grid. Replaces table data from source (mysqldump)."
        )
        tk.Label(
            parent,
            text=hint,
            font=("Arial", 8),
            fg="gray",
            wraplength=480,
        ).pack(anchor=tk.W)

    def _on_result_double_click(self, event=None):
        if self._remigrate_busy:
            return
        sel = self.results_tree.selection()
        if not sel:
            return
        tags = self.results_tree.item(sel[0], "tags")
        if not tags:
            return
        result_key = tags[0]
        result = self.validation_results.get(result_key)
        if not result or not self._result_needs_remigration(result):
            return
        info = self._validation_connection_info(result_key)
        if not self._table_remigration_mode(info):
            return
        self._remigrate_table(result_key, result)

    def _db2_remigration_cfg(self, info: dict, schema: str) -> dict:
        src_db_type_l = (info.get("src_db_type") or "db2").strip().lower()
        return {
            "src_server": info.get("src_server"),
            "src_db": info.get("src_db"),
            "src_user": info.get("src_user") or "",
            "src_password": info.get("src_password") or "",
            "src_port": int(info.get("src_port") or default_port_for_db_type(src_db_type_l)),
            "src_schema": (schema or "").strip(),
            "dest_server": info.get("dest_server"),
            "dest_db": info.get("dest_db"),
            "dest_auth": info.get("dest_auth") or "windows",
            "dest_user": info.get("dest_user") or "",
            "dest_password": info.get("dest_password") or "",
            "truncate_dest": True,
            "create_missing": False,
            "verify_after_copy": True,
            "keep_bcp_files": False,
            "batch_size": 50000,
            "jdbc_max_rows": 2_000_000,
            "jdbc_fetch_size": 50_000,
            "prefer_export_when_unknown": True,
        }

    def _remigrate_table(self, result_key: str, result: dict) -> None:
        table_spec = (result.get("table") or "").strip()
        if not table_spec:
            return
        info = self._validation_connection_info(result_key)
        mode = self._table_remigration_mode(info)
        if not mode:
            messagebox.showwarning(
                "Re-migrate table",
                "Re-migrate supports MySQL/MariaDB (both sides) or DB2 source with "
                "SQL Server / Azure SQL destination.",
            )
            return
        src_db_type_l = (info.get("src_db_type") or "").strip().lower()
        src_is_db2 = mode == "db2"
        try:
            schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                table_spec,
                src_is_db2=src_is_db2,
                src_db_type=src_db_type_l,
                default_src_schema=(self.src_schema_var.get() or "").strip(),
            )
        except ValueError as resolve_err:
            messagebox.showerror("Re-migrate table", str(resolve_err))
            return
        src_qualified = f"{schema}.{name}"
        dest_qualified = f"{dest_schema}.{dest_name}"

        if mode == "mysql":
            dep_text = ""
            try:
                source = self._mysql_endpoint_from_validation_info(info, role="src")
                target = self._mysql_endpoint_from_validation_info(info, role="dest")
                dep_text = format_mysql_table_dependencies_report(
                    analyze_mysql_table_dependencies(source, name, schema=schema),
                    analyze_mysql_table_dependencies(target, dest_name, schema=dest_schema),
                )
            except Exception as e:
                dep_text = f"(Dependency analysis failed: {e})"
            confirm = messagebox.askyesno(
                "Re-migrate table",
                f"Dump `{src_qualified}` from\n  {info.get('src_server')} / {info.get('src_db')}\n"
                f"and load into `{dest_qualified}` on\n  {info.get('dest_server')} / {info.get('dest_db')}\n\n"
                "This replaces data for that table on the target (DROP in dump).\n\n"
                f"Foreign key dependencies:\n{dep_text}\n\n"
                "Restore will temporarily disable FOREIGN_KEY_CHECKS on target. Continue?",
            )
        else:
            confirm = messagebox.askyesno(
                "Re-migrate table",
                f"Extract `{src_qualified}` from DB2\n  {info.get('src_server')} / {info.get('src_db')}\n"
                f"and insert into `{dest_qualified}` on\n  {info.get('dest_server')} / {info.get('dest_db')}\n\n"
                "This disables FKs/triggers on the destination table, truncates it, "
                "reloads all rows from DB2 (JDBC), then re-enables constraints. Continue?",
            )
        if not confirm:
            return

        work_dir = Path.home() / "AzureMigrationTool" / "validation_remigrate"
        self._remigrate_busy = True
        self._log(f"Re-migrating `{src_qualified}` -> `{dest_qualified}`…")
        self._update_status(f"Re-migrating `{name}`…", "blue")
        self._update_progress(0, 100, f"Re-migrate `{name}`: starting…")

        def progress_cb(
            phase: str, step_pct: float, current: int, goal: int, detail: str = ""
        ) -> None:
            def ui() -> None:
                self._update_remigrate_progress(
                    phase, step_pct, current, goal, detail, table_name=name
                )

            self.frame.after(0, ui)

        remigrate_schema = schema
        remigrate_dest_schema = dest_schema
        remigrate_dest_name = dest_name
        row_hint = 0
        try:
            row_hint = int(result.get("src_count") or 0)
        except (TypeError, ValueError):
            row_hint = 0

        def work() -> None:
            try:
                def log(msg: str) -> None:
                    self._log(msg)

                if mode == "mysql":
                    source = self._mysql_endpoint_from_validation_info(info, role="src")
                    target = self._mysql_endpoint_from_validation_info(info, role="dest")
                    run_mysql_table_remigration(
                        source,
                        target,
                        name,
                        work_dir,
                        log,
                        source_schema=remigrate_schema,
                        dest_schema=remigrate_dest_schema,
                        dest_table=remigrate_dest_name,
                        progress_callback=progress_cb,
                    )
                else:
                    cfg = self._db2_remigration_cfg(info, remigrate_schema)
                    run_db2_table_remigration(
                        cfg,
                        src_qualified,
                        work_dir,
                        log,
                        dest_table=dest_qualified,
                        row_hint=row_hint,
                        progress_callback=progress_cb,
                    )
                self._refresh_validation_counts_after_remigrate(result_key, result, info)
                self.frame.after(
                    0,
                    lambda: messagebox.showinfo(
                        "Re-migrate table",
                        f"Table `{dest_qualified}` re-migrated.\n"
                        "Validation row was refreshed with exact COUNT(*) on the same "
                        "source/dest tables validation uses.",
                    ),
                )
                self.frame.after(0, lambda: self._update_status("Re-migrate complete.", "green"))
            except Exception as e:
                self.frame.after(
                    0,
                    lambda: messagebox.showerror("Re-migrate table", str(e)),
                )
                self.frame.after(0, lambda: self._update_status("Re-migrate failed.", "red"))
            finally:
                self._remigrate_busy = False

        threading.Thread(target=work, daemon=True).start()

    def _refresh_validation_counts_after_remigrate(
        self, result_key: str, result: dict, info: dict
    ) -> None:
        """Exact COUNT(*) on source/dest after remigrate; update grid (fast stats lag on InnoDB)."""
        table_spec = (result.get("table") or "").strip()
        if not table_spec:
            return
        src_db_type_l = (info.get("src_db_type") or "mysql").strip().lower()
        dest_db_type_l = (info.get("dest_db_type") or "mysql").strip().lower()
        src_is_db2 = src_db_type_l == "db2"
        try:
            schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                table_spec,
                src_is_db2=src_is_db2,
                src_db_type=src_db_type_l,
                default_src_schema=(self.src_schema_var.get() or "").strip(),
            )
        except ValueError:
            schema, name = "", table_spec
            dest_schema, dest_name = schema, name
        src_conn = None
        dest_conn = None
        try:
            src_conn = connect_to_any_database(
                server=info.get("src_server"),
                database=info.get("src_db"),
                auth=info.get("src_auth"),
                user=info.get("src_user"),
                password=info.get("src_password") or None,
                db_type=src_db_type_l,
                port=int(info.get("src_port") or default_port_for_db_type(src_db_type_l)),
                timeout=60,
            )
            dest_conn = connect_to_any_database(
                server=info.get("dest_server"),
                database=info.get("dest_db"),
                auth=info.get("dest_auth"),
                user=info.get("dest_user"),
                password=info.get("dest_password") or None,
                db_type=dest_db_type_l,
                port=int(info.get("dest_port") or default_port_for_db_type(dest_db_type_l)),
                timeout=60,
            )
            src_ref = self._qual_table_ref(schema, name, src_db_type_l)
            dest_ref = self._qual_table_ref(dest_schema, dest_name, dest_db_type_l)
            src_cur = src_conn.cursor()
            dest_cur = dest_conn.cursor()
            try:
                src_count = self._table_row_count(
                    src_cur,
                    schema,
                    name,
                    src_ref,
                    src_db_type_l,
                    use_exact=True,
                )
                dest_count = self._table_row_count(
                    dest_cur,
                    dest_schema,
                    dest_name,
                    dest_ref,
                    dest_db_type_l,
                    use_exact=True,
                )
            finally:
                try:
                    src_cur.close()
                except Exception:
                    pass
                try:
                    dest_cur.close()
                except Exception:
                    pass
        finally:
            for c in (src_conn, dest_conn):
                if c is not None:
                    try:
                        c.close()
                    except Exception:
                        pass
        status = "Match OK" if src_count == dest_count else "Mismatch"
        diff = abs(src_count - dest_count)
        updated = dict(result)
        updated.update(
            {
                "src_count": src_count,
                "dest_count": dest_count,
                "status": status,
                "differences": (
                    [] if status == "Match OK" else [f"Row count difference: {diff}"]
                ),
            }
        )
        self.validation_results[result_key] = updated

        def ui() -> None:
            for item in self.results_tree.get_children():
                if self.results_tree.item(item, "tags") == (result_key,):
                    vals = list(self.results_tree.item(item, "values") or ())
                    while len(vals) < 6:
                        vals.append("")
                    vals[2] = str(src_count)
                    vals[3] = str(dest_count)
                    vals[4] = status
                    vals[5] = f"{diff} rows" if diff else "0 rows"
                    self.results_tree.item(item, values=tuple(vals))
                    break
            self._log(
                f"Re-migrate refresh — `{table_spec}`: source {src_count:,}, "
                f"dest {dest_count:,} ({status})."
            )
            if getattr(self, "_selected_row_count_result_key", None) == result_key:
                self._on_result_select()

        self.frame.after(0, ui)

    def _update_remigrate_progress(
        self,
        phase: str,
        step_pct: float,
        current: int,
        goal: int,
        detail: str,
        *,
        table_name: str = "",
    ) -> None:
        step_pct = max(0.0, min(100.0, float(step_pct)))
        if phase == "backup":
            overall = step_pct * 0.5
            phase_label = "Step 1/2 — backup"
        elif phase == "restore":
            overall = 50.0 + step_pct * 0.5
            phase_label = "Step 2/2 — restore"
        elif phase == "done":
            overall = 100.0
            phase_label = "Complete"
        else:
            overall = min(5.0, step_pct)
            phase_label = "Preparing"
        tbl = table_name or "table"
        msg = f"Re-migrate `{tbl}` — {phase_label}"
        if goal > 0 and phase in ("backup", "restore"):
            msg += f" ({current:,} / ~{goal:,} bytes)"
        elif detail:
            msg += f" — {detail}"
        self._update_progress(int(overall), 100, msg)

    def _on_result_select(self, event=None):
        """Update detail panel when a result row is selected."""
        for w in self.detail_content_frame.winfo_children():
            w.destroy()
        self.detail_placeholder.pack_forget()
        self.detail_content_frame.pack(fill=tk.X, pady=(4, 0))
        self._selected_identity_result_key = None
        self._selected_row_count_result_key = None
        self._selected_row_by_row_result_key = None
        sel = self.results_tree.selection()
        if not sel:
            self.detail_placeholder.pack(anchor=tk.W)
            self.detail_content_frame.pack_forget()
            return
        item = sel[0]
        tags = self.results_tree.item(item, "tags")
        if not tags:
            self.detail_placeholder.config(text="No detail for this row.")
            self.detail_placeholder.pack(anchor=tk.W)
            return
        result_key = tags[0]
        result = self.validation_results.get(result_key)
        if not result:
            self.detail_placeholder.config(text="Detail not available.")
            self.detail_placeholder.pack(anchor=tk.W)
            return
        self.detail_content_frame.pack(fill=tk.X, pady=(4, 0))
        kind = result.get("type", "row_count")
        if kind == "row_count":
            self.detail_placeholder.pack(anchor=tk.W)
            self.detail_placeholder.config(text=f"Table: {result.get('table', result_key)}")
            for label, value in [
                ("Source rows", str(result.get("src_count", "—"))),
                ("Destination rows", str(result.get("dest_count", "—"))),
                ("Difference", str(abs((result.get("src_count") or 0) - (result.get("dest_count") or 0)))),
            ]:
                row = ttk.Frame(self.detail_content_frame)
                row.pack(anchor=tk.W)
                ttk.Label(row, text=f"{label}: ", font=("Arial", 9, "bold")).pack(side=tk.LEFT)
                ttk.Label(row, text=value).pack(side=tk.LEFT)
            diffs = result.get("differences") or []
            if diffs:
                tk.Label(self.detail_content_frame, text="Note: " + "; ".join(diffs), font=("Arial", 9), wraplength=500).pack(anchor=tk.W)
            tk.Label(
                self.detail_content_frame,
                text="Sample: source = TOP n ordered by key. Destination (SQL Server) = all rows matching those keys "
                "(key lookup), so matches are not limited to the first n rows on the destination. "
                "DB2 destination still uses TOP n on both sides.",
                font=("Arial", 8),
                fg="gray",
                wraplength=500,
            ).pack(anchor=tk.W, pady=(6, 2))
            self._selected_row_count_result_key = result_key
            btn_row = ttk.Frame(self.detail_content_frame)
            btn_row.pack(anchor=tk.W, pady=4)
            ttk.Button(
                btn_row,
                text="Reload sample comparison",
                command=self._load_sample_comparison,
            ).pack(side=tk.LEFT, padx=(0, 8))
            ttk.Button(
                btn_row,
                text="Suggest compare key",
                command=self._suggest_compare_key,
            ).pack(side=tk.LEFT, padx=(0, 8))
            try:
                n_sample = max(1, min(1000, int(self.sample_size_var.get())))
            except (ValueError, TypeError, AttributeError):
                n_sample = 100
            self.detail_export_sample_btn = ttk.Button(btn_row, text=f"Export sample (top {n_sample}) to Excel", 
                                                      command=self._export_sample_to_excel, state=tk.DISABLED)
            self.detail_export_sample_btn.pack(side=tk.LEFT)
            self._add_remigrate_table_button(self.detail_content_frame, result_key, result)
            self.detail_sample_result_label = tk.Label(self.detail_content_frame, text="", font=("Arial", 9), fg="darkgreen", wraplength=500)
            self.detail_sample_result_label.pack(anchor=tk.W)
            self.detail_sample_data_frame = ttk.Frame(self.detail_content_frame)  # for rendered sample row table
            self.detail_sample_data_frame.pack(fill=tk.X, pady=(4, 0))
            # Auto-load sample when row is selected (so user sees sample without hunting for a button)
            self.frame.after(200, self._load_sample_comparison)
        elif kind == "row_by_row":
            self.detail_placeholder.pack(anchor=tk.W)
            self.detail_placeholder.config(text=f"Row-by-row: {result.get('table', result_key)}")
            st = str(result.get("status", "—"))
            st_fg = "darkgreen" if st == "Match OK" else ("#b91c1c" if st == "Mismatch" else "orange")
            for label, value in [
                ("Source rows", str(result.get("src_count", "—"))),
                ("Destination rows", str(result.get("dest_count", "—"))),
                ("Matching rows", str(result.get("match_count", "—"))),
                ("Value mismatches", str(result.get("mismatch_count", "—"))),
                ("Missing on destination", str(result.get("missing_count", "—"))),
            ]:
                row = ttk.Frame(self.detail_content_frame)
                row.pack(anchor=tk.W)
                ttk.Label(row, text=f"{label}: ", font=("Arial", 9, "bold")).pack(side=tk.LEFT)
                ttk.Label(row, text=value).pack(side=tk.LEFT)
            row = ttk.Frame(self.detail_content_frame)
            row.pack(anchor=tk.W)
            ttk.Label(row, text="Status: ", font=("Arial", 9, "bold")).pack(side=tk.LEFT)
            tk.Label(row, text=st, font=("Arial", 9, "bold"), fg=st_fg).pack(side=tk.LEFT)
            key_cols = result.get("key_columns") or []
            key_src = result.get("key_source") or ""
            if key_cols:
                tk.Label(
                    self.detail_content_frame,
                    text=f"Compare key (destination columns): {', '.join(str(c) for c in key_cols)} — {key_src}",
                    font=("Arial", 8),
                    fg="gray",
                    wraplength=520,
                ).pack(anchor=tk.W, pady=(4, 0))
            diffs = result.get("differences") or []
            if diffs:
                tk.Label(
                    self.detail_content_frame,
                    text="; ".join(diffs),
                    font=("Arial", 9),
                    wraplength=520,
                ).pack(anchor=tk.W, pady=(4, 0))
            self._selected_row_by_row_result_key = result_key
            self._last_row_by_row_export_data = result.get("discrepancy_export")
            btn_row = ttk.Frame(self.detail_content_frame)
            btn_row.pack(anchor=tk.W, pady=4)
            exp_state = (
                tk.NORMAL
                if result.get("discrepancy_export")
                else tk.DISABLED
            )
            self.detail_export_rbr_btn = ttk.Button(
                btn_row,
                text=f"Export discrepancies (up to {ROW_BY_ROW_MAX_DISCREPANCIES}) to Excel",
                command=self._export_row_by_row_discrepancies,
                state=exp_state,
            )
            self.detail_export_rbr_btn.pack(side=tk.LEFT)
            self._add_remigrate_table_button(self.detail_content_frame, result_key, result)
            self.detail_rbr_data_frame = ttk.Frame(self.detail_content_frame)
            self.detail_rbr_data_frame.pack(fill=tk.X, pady=(6, 0))
            n_issues = len(result.get("discrepancy_details") or [])
            heading = (
                f"Data discrepancies ({n_issues} shown, max {ROW_BY_ROW_MAX_DISCREPANCIES}). "
                "Red = column value differs or row missing on destination."
            )
            self._render_discrepancy_panels(
                self.detail_rbr_data_frame,
                result.get("discrepancy_details") or [],
                heading=heading,
                banner=result.get("key_warning") or "",
            )
        elif kind == "identity_reseed":
            self.detail_placeholder.pack(anchor=tk.W)
            self.detail_placeholder.config(text=f"Identity check: {result.get('table', result_key)}")
            ident = result.get("ident_current")
            ident_str = str(ident) if ident is not None else "NULL"
            for label, value in [
                ("Identity current", ident_str),
                ("Max (parent)", str(result.get("max_parent", "—"))),
                ("Reseed to (>=)", str(result.get("reseed_to", "—"))),
            ]:
                row = ttk.Frame(self.detail_content_frame)
                row.pack(anchor=tk.W)
                ttk.Label(row, text=f"{label}: ", font=("Arial", 9, "bold")).pack(side=tk.LEFT)
                ttk.Label(row, text=value).pack(side=tk.LEFT)
            max_children = result.get("max_children") or {}
            if max_children:
                ttk.Label(self.detail_content_frame, text="Max in child tables:", font=("Arial", 9, "bold")).pack(anchor=tk.W)
                for child_table, max_id in max_children.items():
                    ttk.Label(self.detail_content_frame, text=f"  {child_table}: {max_id:,}", font=("Arial", 9)).pack(anchor=tk.W)
            self._selected_identity_result_key = result_key
            ttk.Button(self.detail_content_frame, text="Copy reseed script", command=self._copy_reseed_script).pack(anchor=tk.W, pady=(6, 0))
        elif kind == "error":
            self.detail_placeholder.pack(anchor=tk.W)
            self.detail_placeholder.config(text=f"Error: {result.get('table', result_key)}")
            tk.Label(self.detail_content_frame, text=result.get("error", "—"), font=("Arial", 9), wraplength=500).pack(anchor=tk.W)

    def _safe_display_value(self, val, max_len=50):
        """Return a safe string for UI display: handle None, bytes, and truncate long values."""
        if val is None:
            return "—"
        if isinstance(val, (bytes, bytearray)):
            return "<binary>"
        try:
            s = str(val)
        except Exception:
            return "<non-string>"
        if len(s) > max_len:
            return s[:max_len] + "..."
        return s

    def _cells_differ(self, sv, dv) -> bool:
        if sv is None and dv is None:
            return False
        if sv == dv:
            return False
        try:
            if type(sv) is not type(dv):
                if str(sv) == str(dv):
                    return False
        except Exception:
            pass
        return True

    def _diff_columns_for_rows(
        self,
        s_row: dict,
        d_row: dict,
        col_pairs_aligned: List[Tuple[str, str]],
    ) -> List[str]:
        out: List[str] = []
        for sc, dc in col_pairs_aligned:
            if self._cells_differ(s_row.get(sc), d_row.get(dc)):
                out.append(str(dc))
        return out

    def _discrepancy_display_tuple(
        self,
        key_val: str,
        reason: str,
        s_row: dict,
        d_row: Optional[dict],
        col_pairs_aligned: List[Tuple[str, str]],
        *,
        mismatch_cols: Optional[set] = None,
    ) -> Tuple[str, str, dict, dict, List[str], set]:
        display_cols = [dc for sc, dc in col_pairs_aligned]
        src_by_dest = {dc: sc for sc, dc in col_pairs_aligned}
        if mismatch_cols is None:
            if d_row is None:
                mismatch_cols = set(display_cols)
            else:
                mismatch_cols = set(
                    self._diff_columns_for_rows(s_row, d_row, col_pairs_aligned)
                )
        src_d = {
            str(dc): self._safe_display_value(s_row.get(src_by_dest[dc]), max_len=200)
            for dc in display_cols
        }
        if d_row is None:
            dest_d = {str(dc): "—" for dc in display_cols}
        else:
            dest_d = {
                str(dc): self._safe_display_value(d_row.get(dc), max_len=200)
                for dc in display_cols
            }
        return (key_val, reason, src_d, dest_d, display_cols, mismatch_cols)

    def _render_discrepancy_panels(
        self,
        parent: ttk.Frame,
        details: list,
        *,
        heading: str,
        banner: str = "",
        max_issue_blocks: int = ROW_BY_ROW_MAX_DISCREPANCIES,
        max_cols_per_row: int = 25,
    ) -> None:
        for w in parent.winfo_children():
            w.destroy()
        if banner:
            tk.Label(
                parent,
                text=banner,
                fg="#b45309",
                font=("Arial", 9),
                wraplength=520,
                justify=tk.LEFT,
            ).pack(anchor=tk.W, pady=(0, 8))
        if not details:
            tk.Label(parent, text="No row-level discrepancy detail.", fg="gray").pack(
                anchor=tk.W
            )
            return
        tk.Label(parent, text=heading, font=("Arial", 9, "bold")).pack(anchor=tk.W)
        for idx, detail_row in enumerate(details[:max_issue_blocks], 1):
            if len(detail_row) == 6:
                key_val, reason, src_d, dest_d, cols, mismatch_cols = detail_row
            else:
                key_val, reason, src_d, dest_d, cols = detail_row[:5]
                mismatch_cols = set()
            sub = ttk.LabelFrame(
                parent,
                text=f"Issue {idx}: key={key_val} — {reason}",
                padding=4,
            )
            sub.pack(fill=tk.X, pady=(4, 0))
            h_f = ttk.Frame(sub)
            h_f.pack(fill=tk.X)
            ttk.Label(h_f, text="Column", width=18).pack(side=tk.LEFT, padx=1)
            ttk.Label(h_f, text="Source", width=22).pack(side=tk.LEFT, padx=1)
            ttk.Label(h_f, text="Destination", width=22).pack(side=tk.LEFT, padx=1)
            for col in cols[:max_cols_per_row]:
                row_f = ttk.Frame(sub)
                row_f.pack(fill=tk.X)
                is_mismatch = col in mismatch_cols
                bg = "#ffcccc" if is_mismatch else None
                tk.Label(
                    row_f,
                    text=str(col)[:30],
                    width=18,
                    anchor=tk.W,
                    bg=bg,
                    font=("Arial", 8),
                ).pack(side=tk.LEFT, padx=1)
                tk.Label(
                    row_f,
                    text=src_d.get(col, "—"),
                    width=22,
                    anchor=tk.W,
                    wraplength=200,
                    bg=bg,
                    font=("Arial", 8),
                ).pack(side=tk.LEFT, padx=1)
                tk.Label(
                    row_f,
                    text=dest_d.get(col, "—"),
                    width=22,
                    anchor=tk.W,
                    wraplength=200,
                    bg=bg,
                    font=("Arial", 8),
                ).pack(side=tk.LEFT, padx=1)

    def _suggest_compare_key(self):
        """
        Fetch an unordered sample, greedily extend the current resolved key with columns
        until rows are unique in the sample (if possible), then offer to apply to override.
        """
        key = getattr(self, "_selected_row_count_result_key", None)
        if not key:
            messagebox.showwarning(
                "Suggest compare key",
                "Select a row-count result row in the table first.",
            )
            return
        result = self.validation_results.get(key)
        if not result or result.get("type") != "row_count":
            messagebox.showwarning(
                "Suggest compare key",
                "Select a row-count validation result.",
            )
            return
        table = result.get("table", "")
        src_is_db2 = (self.src_db_type_var.get() or "").strip().lower() == "db2"
        try:
            schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                table,
                src_is_db2=src_is_db2,
                default_src_schema=(self.src_schema_var.get() or "").strip(),
            )
        except ValueError as resolve_err:
            messagebox.showwarning("Suggest compare key", str(resolve_err))
            return
        if not name:
            return
        conn_info = None
        if "." in key:
            src_db_from_key = key.split(".", 1)[0]
            conn_info = getattr(self, "_bulk_connection_map", {}).get(src_db_from_key)

        lbl = getattr(self, "detail_sample_result_label", None)
        if lbl:
            lbl.config(
                text="Analyzing sample to suggest compare key (unordered TOP n)...",
                fg="blue",
            )

        def run_suggest():
            err = None
            n_analyzed = 0
            override_str = ""
            unique = False
            status_note = ""
            n_distinct = 0
            src_conn = None
            dest_conn = None
            try:
                try:
                    n_sample = max(50, min(1000, int(self.sample_size_var.get())))
                except (ValueError, TypeError, AttributeError):
                    n_sample = 100

                if conn_info:
                    src_conn = connect_to_any_database(
                        server=conn_info.get("src_server"),
                        database=conn_info.get("src_db"),
                        auth=conn_info.get("src_auth"),
                        user=conn_info.get("src_user"),
                        password=conn_info.get("src_password") or None,
                        db_type=conn_info.get("src_db_type", "sqlserver"),
                        port=int(conn_info.get("src_port") or 1433),
                        timeout=30,
                    )
                    dest_conn = connect_to_any_database(
                        server=conn_info.get("dest_server"),
                        database=conn_info.get("dest_db"),
                        auth=conn_info.get("dest_auth"),
                        user=conn_info.get("dest_user"),
                        password=conn_info.get("dest_password") or None,
                        db_type=conn_info.get("dest_db_type", "sqlserver"),
                        port=int(conn_info.get("dest_port") or 1433),
                        timeout=30,
                    )
                    src_db_type_val = (
                        conn_info.get("src_db_type") or "sqlserver"
                    ).strip().lower()
                else:
                    src_conn = connect_to_any_database(
                        server=self.src_server_var.get(),
                        database=self.src_db_var.get(),
                        auth=self.src_auth_var.get(),
                        user=self.src_user_var.get(),
                        password=self.src_password_var.get() or None,
                        db_type=self.src_db_type_var.get(),
                        port=int(self.src_port_var.get() or default_port_for_db_type(self.src_db_type_var.get())),
                        timeout=30,
                    )
                    dest_conn = connect_to_any_database(
                        server=self.dest_server_var.get(),
                        database=self.dest_db_var.get(),
                        auth=self.dest_auth_var.get(),
                        user=self.dest_user_var.get(),
                        password=self.dest_password_var.get() or None,
                        db_type=self.dest_db_type_var.get(),
                        port=int(self.dest_port_var.get() or default_port_for_db_type(self.dest_db_type_var.get())),
                        timeout=30,
                    )
                    src_db_type_val = (
                        self.src_db_type_var.get() or ""
                    ).strip().lower()

                src_is_db2 = src_db_type_val == "db2"
                src_cur = src_conn.cursor()
                dest_cur = dest_conn.cursor()

                if src_is_db2:
                    src_cols_meta = fetch_db2_column_names(src_cur, schema, name)
                elif is_mysql_db_type(src_db_type_val):
                    src_cols_meta = fetch_mysql_column_names(src_cur, schema, name)
                else:
                    src_cols_meta = fetch_sqlserver_column_names(src_cur, schema, name)
                dest_db_type_val = (
                    self.dest_db_type_var.get() or "sqlserver"
                ).strip().lower()
                dest_cols_meta = self._dest_column_names(
                    dest_cur, dest_db_type_val, dest_schema, dest_name
                )
                col_pairs = pair_columns_case_insensitive(
                    src_cols_meta, dest_cols_meta
                )
                dest_pk = self._dest_pk_columns(
                    dest_cur, dest_db_type_val, dest_schema, dest_name
                )
                if src_is_db2:
                    src_pk = fetch_db2_pk_columns(src_cur, schema, name)
                elif is_mysql_db_type(src_db_type_val):
                    src_pk = fetch_mysql_pk_columns(src_cur, schema, name)
                else:
                    src_pk = fetch_sqlserver_pk_columns(src_cur, schema, name)
                override = (
                    (self.compare_key_override_var.get() or "").strip()
                    if getattr(self, "compare_key_override_var", None)
                    else ""
                )
                key_pairs, _key_source = resolve_compare_key_pairs(
                    col_pairs, dest_pk, src_pk, override or None
                )

                if not col_pairs:
                    err = (
                        "No overlapping column names between source and destination "
                        "for this table."
                    )
                else:
                    if src_is_db2:
                        src_sql = (
                            f'SELECT * FROM "{schema}"."{name}" '
                            f"FETCH FIRST {n_sample} ROWS ONLY"
                        )
                    elif is_mysql_db_type(src_db_type_val):
                        src_sql = (
                            f"SELECT * FROM {mysql_table_ref(schema, name)} LIMIT {int(n_sample)}"
                        )
                    else:
                        src_sql = (
                            f"SELECT TOP ({n_sample}) * FROM [{schema}].[{name}]"
                        )
                    if is_mysql_db_type(dest_db_type_val):
                        dest_sql = (
                            f"SELECT * FROM {mysql_table_ref(dest_schema, dest_name)} "
                            f"LIMIT {int(n_sample)}"
                        )
                    elif dest_db_type_val == "db2":
                        dest_sql = (
                            f'SELECT * FROM "{dest_schema}"."{dest_name}" '
                            f"FETCH FIRST {n_sample} ROWS ONLY"
                        )
                    else:
                        dest_sql = (
                            f"SELECT TOP ({n_sample}) * FROM "
                            f"[{dest_schema}].[{dest_name}]"
                        )
                    src_cur.execute(src_sql)
                    dest_cur.execute(dest_sql)
                    src_cols = [
                        str(d[0]) if d[0] is not None else ""
                        for d in (src_cur.description or [])
                    ]
                    dest_cols = [
                        str(d[0]) if d[0] is not None else ""
                        for d in (dest_cur.description or [])
                    ]
                    src_rows = [tuple(r) for r in src_cur.fetchall()]
                    dest_rows = [tuple(r) for r in dest_cur.fetchall()]

                    def to_dict(cols, row):
                        return dict(zip(cols, row)) if cols else {}

                    src_list = [to_dict(src_cols, r) for r in src_rows]
                    if not src_list:
                        err = "No rows returned in the sample query for this table."
                    else:
                        col_pairs_aligned = align_pairs_to_cursor_columns(
                            col_pairs, src_cols, dest_cols
                        )
                        key_pairs_aligned = align_pairs_to_cursor_columns(
                            key_pairs, src_cols, dest_cols
                        )
                        if not key_pairs_aligned and col_pairs_aligned:
                            key_pairs_aligned = [col_pairs_aligned[0]]

                        suggested, unique, status_note = (
                            greedy_expand_key_until_unique_in_sample(
                                key_pairs_aligned,
                                col_pairs_aligned,
                                src_list,
                            )
                        )
                        override_str = format_compare_key_override(suggested)
                        n_analyzed = len(src_list)
                        n_distinct = distinct_key_count_in_sample(
                            src_list, suggested
                        )
            except Exception as e:
                err = str(e)
            finally:
                for c in (src_conn, dest_conn):
                    if c is not None:
                        try:
                            c.close()
                        except Exception:
                            pass

            def finish():
                if getattr(self, "_selected_row_count_result_key", None) != key:
                    return
                if err:
                    if lbl and lbl.winfo_exists():
                        lbl.config(text=f"Suggest key failed: {err[:120]}...", fg="red")
                    messagebox.showerror("Suggest compare key failed", err)
                    return
                if not override_str:
                    if lbl and lbl.winfo_exists():
                        lbl.config(text="No suggested key produced.", fg="gray")
                    messagebox.showinfo(
                        "Suggest compare key",
                        "No suggested key was produced.",
                    )
                    return
                status_readable = {
                    "already_unique": "already unique (current key is enough in this sample)",
                    "expanded": "added columns until rows were unique in the sample",
                    "partial": "could not reach full uniqueness with available columns",
                }.get(status_note, status_note)
                lines = [
                    f"Sample rows analyzed: {n_analyzed}",
                    f"Distinct keys with suggested columns: {n_distinct} / {n_analyzed}",
                    "",
                    "Suggested columns (destination names):",
                    override_str,
                    "",
                    f"Status: {status_readable}"
                    + ("." if unique else " (not all rows have a distinct key)."),
                ]
                if not unique:
                    lines.append(
                        "\nKeys may still collide in the full table, or you may need "
                        "a larger sample size."
                    )
                msg = "\n".join(lines)
                apply_ok = messagebox.askyesno(
                    "Apply suggested compare key?",
                    msg
                    + "\n\nApply to 'Compare sample rows by key' and reload sample comparison?",
                )
                if apply_ok:
                    self.compare_key_override_var.set(override_str)
                    self._load_sample_comparison()
                elif lbl and lbl.winfo_exists():
                    short = override_str if len(override_str) < 80 else override_str[:77] + "..."
                    lbl.config(
                        text=f"Suggested key (not applied): {short} — "
                        f"{'unique in sample' if unique else 'partial'}",
                        fg="#b45309" if not unique else "darkgreen",
                    )

            self.frame.after(0, finish)

        threading.Thread(target=run_suggest, daemon=True).start()

    def _load_sample_comparison(self):
        """Load a sample of rows from source and destination and compare (including identity columns)."""
        key = getattr(self, "_selected_row_count_result_key", None)
        if not key:
            return
        result = self.validation_results.get(key)
        if not result or result.get("type") != "row_count":
            return
        table = result.get("table", "")
        src_is_db2 = (self.src_db_type_var.get() or "").strip().lower() == "db2"
        try:
            schema, name, dest_schema, dest_name = self._resolve_src_dest_table(
                table,
                src_is_db2=src_is_db2,
                default_src_schema=(self.src_schema_var.get() or "").strip(),
            )
        except ValueError as resolve_err:
            lbl = getattr(self, "detail_sample_result_label", None)
            if lbl:
                lbl.config(text=str(resolve_err), fg="red")
            return
        if not name:
            return
        # Use bulk connection info if this result came from bulk validation (key is "src_db.schema.table")
        conn_info = None
        if "." in key:
            src_db_from_key = key.split(".", 1)[0]
            conn_info = getattr(self, "_bulk_connection_map", {}).get(src_db_from_key)
        lbl = getattr(self, "detail_sample_result_label", None)
        if lbl:
            lbl.config(text="Loading sample (source & destination, incl. identity columns)...", fg="blue")
        def run_sample():
            msg = ""
            mismatch_display = []
            export_data = None
            key_dup_banner = ""
            try:
                if conn_info:
                    src_conn = connect_to_any_database(
                        server=conn_info.get("src_server"),
                        database=conn_info.get("src_db"),
                        auth=conn_info.get("src_auth"),
                        user=conn_info.get("src_user"),
                        password=conn_info.get("src_password") or None,
                        db_type=conn_info.get("src_db_type", "sqlserver"),
                        port=int(conn_info.get("src_port") or 1433),
                        timeout=15
                    )
                    dest_conn = connect_to_any_database(
                        server=conn_info.get("dest_server"),
                        database=conn_info.get("dest_db"),
                        auth=conn_info.get("dest_auth"),
                        user=conn_info.get("dest_user"),
                        password=conn_info.get("dest_password") or None,
                        db_type=conn_info.get("dest_db_type", "sqlserver"),
                        port=int(conn_info.get("dest_port") or 1433),
                        timeout=15
                    )
                    src_db_type_val = (conn_info.get("src_db_type") or "sqlserver").strip().lower()
                else:
                    src_conn = connect_to_any_database(
                        server=self.src_server_var.get(),
                        database=self.src_db_var.get(),
                        auth=self.src_auth_var.get(),
                        user=self.src_user_var.get(),
                        password=self.src_password_var.get() or None,
                        db_type=self.src_db_type_var.get(),
                        port=int(self.src_port_var.get() or default_port_for_db_type(self.src_db_type_var.get())),
                        timeout=15
                    )
                    dest_conn = connect_to_any_database(
                        server=self.dest_server_var.get(),
                        database=self.dest_db_var.get(),
                        auth=self.dest_auth_var.get(),
                        user=self.dest_user_var.get(),
                        password=self.dest_password_var.get() or None,
                        db_type=self.dest_db_type_var.get(),
                        port=int(self.dest_port_var.get() or default_port_for_db_type(self.dest_db_type_var.get())),
                        timeout=15
                    )
                    src_db_type_val = (self.src_db_type_var.get() or "").strip().lower()
                try:
                    n_rows = max(1, min(1000, int(self.sample_size_var.get())))
                except (ValueError, TypeError, AttributeError):
                    n_rows = 100
                src_is_db2 = src_db_type_val == "db2"
                src_cur = src_conn.cursor()
                dest_cur = dest_conn.cursor()

                if src_is_db2:
                    src_cols_meta = fetch_db2_column_names(src_cur, schema, name)
                elif is_mysql_db_type(src_db_type_val):
                    src_cols_meta = fetch_mysql_column_names(src_cur, schema, name)
                else:
                    src_cols_meta = fetch_sqlserver_column_names(src_cur, schema, name)
                if conn_info:
                    dest_db_type_l_meta = (
                        conn_info.get("dest_db_type") or "sqlserver"
                    ).strip().lower()
                else:
                    dest_db_type_l_meta = (
                        self.dest_db_type_var.get() or "sqlserver"
                    ).strip().lower()
                dest_cols_meta = self._dest_column_names(
                    dest_cur, dest_db_type_l_meta, dest_schema, dest_name
                )
                col_pairs = pair_columns_case_insensitive(src_cols_meta, dest_cols_meta)

                dest_pk = self._dest_pk_columns(
                    dest_cur, dest_db_type_l_meta, dest_schema, dest_name
                )
                if src_is_db2:
                    src_pk = fetch_db2_pk_columns(src_cur, schema, name)
                elif is_mysql_db_type(src_db_type_val):
                    src_pk = fetch_mysql_pk_columns(src_cur, schema, name)
                else:
                    src_pk = fetch_sqlserver_pk_columns(src_cur, schema, name)

                override = (
                    (self.compare_key_override_var.get() or "").strip()
                    if getattr(self, "compare_key_override_var", None)
                    else ""
                )
                key_pairs, key_source = resolve_compare_key_pairs(
                    col_pairs, dest_pk, src_pk, override or None
                )

                if not col_pairs:
                    msg = (
                        "Sample loaded but no overlapping column names "
                        "(case-insensitive) between source and destination."
                    )
                    mismatch_display = []
                    export_data = None
                    src_conn.close()
                    dest_conn.close()
                else:
                    src_key_order = [sc for sc, _ in key_pairs]
                    dest_key_order = [dc for _, dc in key_pairs]

                    if src_is_db2:
                        src_table_ref = f'"{schema}"."{name}"'
                        src_ob = db2_order_by_clause(src_key_order)
                        src_sql = (
                            f"SELECT * FROM {src_table_ref}{src_ob} "
                            f"FETCH FIRST {n_rows} ROWS ONLY"
                        )
                    elif is_mysql_db_type(src_db_type_val):
                        src_table_ref = mysql_table_ref(schema, name)
                        ob_cols = ", ".join(f"`{c}`" for c in src_key_order)
                        src_ob = f" ORDER BY {ob_cols}" if ob_cols else ""
                        src_sql = f"SELECT * FROM {src_table_ref}{src_ob} LIMIT {int(n_rows)}"
                    else:
                        src_table_ref = f"[{schema}].[{name}]"
                        src_ob = sqlserver_order_by_clause(src_key_order)
                        src_sql = (
                            f"SELECT TOP ({n_rows}) * FROM {src_table_ref}{src_ob}"
                        )

                    if conn_info:
                        dest_db_type_l = (
                            conn_info.get("dest_db_type") or "sqlserver"
                        ).strip().lower()
                    else:
                        dest_db_type_l = (
                            self.dest_db_type_var.get() or "sqlserver"
                        ).strip().lower()
                    dest_is_db2 = dest_db_type_l == "db2"
                    dest_is_mysql = is_mysql_db_type(dest_db_type_l)
                    dest_used_key_lookup = False

                    src_cur.execute(src_sql)
                    src_cols = [
                        str(d[0]) if d[0] is not None else ""
                        for d in (src_cur.description or [])
                    ]
                    src_rows = [tuple(r) for r in src_cur.fetchall()]

                    def to_dict(cols, row):
                        return dict(zip(cols, row)) if cols else {}

                    src_list = [to_dict(src_cols, r) for r in src_rows]

                    col_pairs_aligned = align_pairs_to_cursor_columns(
                        col_pairs, src_cols, dest_cols_meta
                    )
                    key_pairs_aligned = align_pairs_to_cursor_columns(
                        key_pairs, src_cols, dest_cols_meta
                    )
                    if not key_pairs_aligned and col_pairs_aligned:
                        key_pairs_aligned = [col_pairs_aligned[0]]
                        key_source = f"{key_source} (aligned to cursor names)"

                    dest_list = []
                    dest_cols = []

                    if dest_is_db2:
                        dref = f'"{dest_schema}"."{dest_name}"'
                        dest_ob = db2_order_by_clause(dest_key_order)
                        dest_sql = (
                            f"SELECT * FROM {dref}{dest_ob} "
                            f"FETCH FIRST {n_rows} ROWS ONLY"
                        )
                        dest_cur.execute(dest_sql)
                        dest_cols = [
                            str(d[0]) if d[0] is not None else ""
                            for d in (dest_cur.description or [])
                        ]
                        dest_rows = [tuple(r) for r in dest_cur.fetchall()]
                        dest_list = [
                            to_dict(dest_cols, r) for r in dest_rows
                        ]
                    elif dest_is_mysql:
                        dref = mysql_table_ref(dest_schema, dest_name)
                        ob_cols = ", ".join(f"`{c}`" for c in dest_key_order)
                        dest_ob = f" ORDER BY {ob_cols}" if ob_cols else ""
                        dest_sql = (
                            f"SELECT * FROM {dref}{dest_ob} LIMIT {int(n_rows)}"
                        )
                        dest_cur.execute(dest_sql)
                        dest_cols = [
                            str(d[0]) if d[0] is not None else ""
                            for d in (dest_cur.description or [])
                        ]
                        dest_rows = [tuple(r) for r in dest_cur.fetchall()]
                        dest_list = [to_dict(dest_cols, r) for r in dest_rows]
                    elif src_list:
                        dest_used_key_lookup = True
                        dest_key_cols = [dc for _, dc in key_pairs_aligned]
                        key_tuples = [
                            normalize_compare_key_tuple(
                                row_key_tuple(s, key_pairs_aligned, "src")
                            )
                            for s in src_list
                        ]
                        if dest_is_mysql:
                            dest_cols, dest_rows = (
                                fetch_mysql_rows_matching_composite_keys(
                                    dest_cur,
                                    dest_schema,
                                    dest_name,
                                    dest_key_cols,
                                    key_tuples,
                                )
                            )
                        else:
                            dest_cols, dest_rows = (
                                fetch_sqlserver_rows_matching_composite_keys(
                                    dest_cur,
                                    dest_schema,
                                    dest_name,
                                    dest_key_cols,
                                    key_tuples,
                                )
                            )
                        dest_list = [
                            to_dict(dest_cols, r) for r in dest_rows
                        ]
                    else:
                        dest_cols = [str(c) for c in dest_cols_meta]

                    col_pairs_aligned = align_pairs_to_cursor_columns(
                        col_pairs, src_cols, dest_cols
                    )
                    key_pairs_aligned = align_pairs_to_cursor_columns(
                        key_pairs, src_cols, dest_cols
                    )
                    if not key_pairs_aligned and col_pairs_aligned:
                        key_pairs_aligned = [col_pairs_aligned[0]]
                        key_source = f"{key_source} (aligned to cursor names)"

                    src_conn.close()
                    dest_conn.close()

                    display_cols = [dc for sc, dc in col_pairs_aligned]
                    src_by_dest = {dc: sc for sc, dc in col_pairs_aligned}

                    src_has_dups, src_nkeys, src_ukeys, src_multi = (
                        sample_key_duplicate_stats(
                            src_list, key_pairs_aligned, "src"
                        )
                    )
                    dest_has_dups, dest_nkeys, dest_ukeys, dest_multi = (
                        sample_key_duplicate_stats(
                            dest_list, key_pairs_aligned, "dest"
                        )
                    )
                    warn_lines = []
                    if src_has_dups:
                        sex = format_duplicate_key_examples(
                            src_list, key_pairs_aligned, "src"
                        )
                        warn_lines.append(
                            f"Source sample: {src_nkeys} rows but only {src_ukeys} "
                            f"distinct key(s) ({src_multi} key value(s) repeat). "
                            "Several source rows can match the same destination row."
                        )
                        if sex:
                            warn_lines.append(
                                "Repeated source keys (examples): " + "; ".join(sex)
                            )
                    if dest_has_dups:
                        dex = format_duplicate_key_examples(
                            dest_list, key_pairs_aligned, "dest"
                        )
                        if dest_used_key_lookup:
                            warn_lines.append(
                                f"Destination: {dest_nkeys} row(s) fetched by key; "
                                f"only {dest_ukeys} distinct key(s) ({dest_multi} repeat). "
                                "Multiple rows per key: one is used for comparison."
                            )
                        else:
                            warn_lines.append(
                                f"Destination sample: {dest_nkeys} rows but only {dest_ukeys} "
                                f"distinct key(s) ({dest_multi} key value(s) repeat). "
                                "Only one destination row per key is kept (last in sample order)."
                            )
                        if dex:
                            warn_lines.append(
                                "Repeated destination keys (examples): "
                                + "; ".join(dex)
                            )
                    if warn_lines:
                        key_dup_banner = (
                            "WARNING: Comparison key is NOT unique in this sample — "
                            "mismatch results can be misleading.\n"
                            "Fix: add columns under 'Compare sample rows by key' "
                            "(use your full PK / unique business key), or define a "
                            "unique key in the database.\n\n"
                            + "\n".join(warn_lines)
                        )

                    dest_by_key = {}
                    for d in dest_list:
                        kt = normalize_compare_key_tuple(
                            row_key_tuple(d, key_pairs_aligned, "dest")
                        )
                        dest_by_key[kt] = d

                    match_count = 0
                    mismatch_rows = []
                    export_rows = []
                    key_cols_label = ", ".join(
                        str(dc) for _, dc in key_pairs_aligned
                    )

                    for s in src_list:
                        kt = normalize_compare_key_tuple(
                            row_key_tuple(s, key_pairs_aligned, "src")
                        )
                        d = dest_by_key.get(kt)
                        key_str = format_key_for_display(kt)

                        if d is None:
                            if len(mismatch_rows) < 5:
                                mismatch_rows.append(
                                    (kt, "Missing in destination", None, s, None)
                                )
                            status = "Missing in destination"
                            diff_cols = list(display_cols)
                            export_row = {
                                "Key": key_str,
                                "Status": status,
                                "Mismatch_Columns": ",".join(diff_cols)[:500],
                            }
                            for sc, dc in col_pairs_aligned:
                                export_row["Source_" + str(dc)] = (
                                    self._safe_display_value(s.get(sc), max_len=200)
                                )
                                export_row["Dest_" + str(dc)] = "—"
                            export_rows.append(export_row)
                            continue

                        same = True
                        diff_cols = []
                        for sc, dc in col_pairs_aligned:
                            sv, dv = s.get(sc), d.get(dc)
                            if sv != dv and not (sv is None and dv is None):
                                same = False
                                diff_cols.append(str(dc))
                        if same:
                            match_count += 1
                            status = "Match"
                        else:
                            if len(mismatch_rows) < 5:
                                mismatch_rows.append(
                                    (
                                        kt,
                                        "Value mismatch",
                                        ", ".join(diff_cols[:5]),
                                        s,
                                        d,
                                    )
                                )
                            status = "Value mismatch"
                        export_row = {
                            "Key": key_str,
                            "Status": status,
                            "Mismatch_Columns": ",".join(diff_cols)[:500],
                        }
                        for sc, dc in col_pairs_aligned:
                            export_row["Source_" + str(dc)] = (
                                self._safe_display_value(s.get(sc), max_len=200)
                            )
                            export_row["Dest_" + str(dc)] = (
                                self._safe_display_value(d.get(dc), max_len=200)
                            )
                        export_rows.append(export_row)

                    total = len(src_list)
                    export_data = (
                        {
                            "table": f"{schema}.{name}",
                            "key_col": key_cols_label,
                            "key_source": key_source,
                            "rows": export_rows,
                            "key_duplicate_warning": key_dup_banner or None,
                        }
                        if export_rows
                        else None
                    )
                    msg = (
                        f"Sample: {total} source rows. Key [{key_cols_label}] "
                        f"({key_source}). Matching: {match_count}. "
                        f"Mismatches: {total - match_count}."
                    )
                    if dest_used_key_lookup:
                        msg += (
                            " Destination: rows loaded by key lookup (every row "
                            "on SQL Server that matches a sample key), not TOP n only."
                        )
                    if key_dup_banner:
                        msg = key_dup_banner + "\n\n" + msg
                    if mismatch_rows:
                        msg += "\nFirst mismatches: " + "; ".join(
                            f"key={format_key_for_display(m[0])} ({m[1]}: {m[2] or ''})"
                            for m in mismatch_rows
                        )

                    mismatch_display = []
                    for m in mismatch_rows[:5]:
                        kt, reason, _, s_row, d_row = m
                        key_val = format_key_for_display(kt)
                        src_d = {
                            str(dc): self._safe_display_value(s_row.get(src_by_dest[dc]))
                            for dc in display_cols
                        }
                        if d_row is None:
                            dest_d = {str(dc): "—" for dc in display_cols}
                            mismatch_cols = set(display_cols)
                        else:
                            dest_d = {
                                str(dc): self._safe_display_value(d_row.get(dc))
                                for dc in display_cols
                            }
                            mismatch_cols = {
                                dc
                                for sc, dc in col_pairs_aligned
                                if s_row.get(sc) != d_row.get(dc)
                                and not (
                                    s_row.get(sc) is None and d_row.get(dc) is None
                                )
                            }
                        mismatch_display.append(
                            (key_val, reason, src_d, dest_d, display_cols, mismatch_cols)
                        )
            except Exception as e:
                msg = f"Sample comparison failed: {e}"
                mismatch_display = []
                export_data = None
                key_dup_banner = ""

            def update_ui(m=msg, details=None, export_data=None, dup_banner=""):
                if details is None:
                    details = []
                l = getattr(self, "detail_sample_result_label", None)
                if l and l.winfo_exists() and getattr(self, "_selected_row_count_result_key", None) == key:
                    if "failed" in m.lower():
                        fg = "red"
                    elif dup_banner or (
                        "WARNING: Comparison key" in m
                        or "NOT unique" in m
                    ):
                        fg = "#b45309"
                    else:
                        fg = "darkgreen"
                    l.config(text=m, fg=fg)
                if getattr(self, "_selected_row_count_result_key", None) == key and export_data is not None:
                    self._last_sample_export_data = export_data
                    btn = getattr(self, "detail_export_sample_btn", None)
                    if btn and btn.winfo_exists():
                        btn.config(state=tk.NORMAL)
                frame = getattr(self, "detail_sample_data_frame", None)
                if not frame or not frame.winfo_exists() or getattr(self, "_selected_row_count_result_key", None) != key:
                    return
                self._render_discrepancy_panels(
                    frame,
                    details,
                    heading="Sample row data (first 5 mismatches, values truncated). Red = differing value.",
                    banner=dup_banner,
                    max_issue_blocks=5,
                )
            self.frame.after(
                0,
                lambda m=msg, d=mismatch_display, ed=export_data, b=key_dup_banner: update_ui(
                    m, d, ed, b
                ),
            )
        threading.Thread(target=run_sample, daemon=True).start()

    def _export_sample_to_excel(self):
        """Export the current table's sample (top 100) to Excel. Uses cached data from last sample load."""
        key = getattr(self, "_selected_row_count_result_key", None)
        if not key:
            messagebox.showwarning("Export", "Select a row-count result row first.")
            return
        data = getattr(self, "_last_sample_export_data", None)
        if not data or not data.get("rows"):
            messagebox.showwarning("Export", "Load sample comparison first (select the row and wait for sample to load).")
            return
        result = self.validation_results.get(key)
        current_table = (result.get("table") or key) if result else key
        if data.get("table") != current_table:
            messagebox.showwarning("Export", "Sample data is for another table. Click 'Reload sample comparison' for this table first.")
            return
        filename = filedialog.asksaveasfilename(
            defaultextension=".xlsx",
            filetypes=[("Excel files", "*.xlsx"), ("All files", "*.*")],
            initialfile=f"Sample_{data.get('table', 'table').replace('.', '_')}.xlsx"
        )
        if not filename:
            return
        try:
            import pandas as pd
            rows = data["rows"]
            if not rows:
                messagebox.showwarning("Export", "No sample rows to export.")
                return
            df = pd.DataFrame(rows)
            sheet_name = f"Sample_{len(rows)}"[:31]  # Excel sheet name max 31 chars
            df.to_excel(filename, index=False, sheet_name=sheet_name)
            messagebox.showinfo("Success", f"Sample ({len(rows)} rows) exported to:\n{filename}")
        except Exception as e:
            messagebox.showerror("Export failed", str(e))

    def _export_row_by_row_discrepancies(self):
        """Export stored row-by-row discrepancies (up to 100) for the selected table."""
        key = getattr(self, "_selected_row_by_row_result_key", None)
        if not key:
            messagebox.showwarning(
                "Export",
                "Select a row-by-row result row first.",
            )
            return
        data = getattr(self, "_last_row_by_row_export_data", None)
        if not data or not data.get("rows"):
            messagebox.showwarning(
                "Export",
                "No discrepancies recorded for this table (it may have matched).",
            )
            return
        result = self.validation_results.get(key)
        current_table = (result.get("table") or key) if result else key
        if data.get("table") != current_table:
            messagebox.showwarning("Export", "Discrepancy data is for another table.")
            return
        filename = filedialog.asksaveasfilename(
            defaultextension=".xlsx",
            filetypes=[("Excel files", "*.xlsx"), ("All files", "*.*")],
            initialfile=f"RowByRow_{data.get('table', 'table').replace('.', '_')}.xlsx",
        )
        if not filename:
            return
        try:
            import pandas as pd

            rows = data["rows"]
            df = pd.DataFrame(rows)
            sheet_name = "Discrepancies"[:31]
            with pd.ExcelWriter(filename, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name=sheet_name)
                warn = data.get("key_duplicate_warning")
                if warn:
                    meta = pd.DataFrame(
                        [{"Note": warn, "Key columns": data.get("key_col", "")}]
                    )
                    meta.to_excel(writer, index=False, sheet_name="Key_info"[:31])
            messagebox.showinfo(
                "Success",
                f"Exported {len(rows)} discrepancy row(s) to:\n{filename}",
            )
        except Exception as e:
            messagebox.showerror("Export failed", str(e))

    def _copy_reseed_script(self):
        """Copy reseed script for the selected identity result to clipboard."""
        if not getattr(self, "_selected_identity_result_key", None):
            return
        result = self.validation_results.get(self._selected_identity_result_key)
        if not result or result.get("type") != "identity_reseed":
            return
        schema_table = result.get("schema_table") or result.get("table", "")
        reseed_to = result.get("reseed_to")
        if reseed_to is None:
            return
        script = f"DBCC CHECKIDENT ('{schema_table}', RESEED, {reseed_to});"
        self.frame.clipboard_clear()
        self.frame.clipboard_append(script)
        try:
            messagebox.showinfo("Copied", "Reseed script copied to clipboard.")
        except Exception:
            pass

    def _run_identity_reseed_checks(self, dest_cur, dest_db, context):
        """Check identity columns on destination: flag if IDENT_CURRENT < max in parent or any child (reseed risk)."""
        self._log("Running identity vs max-ID check (destination)...", logging.INFO, context)
        dest_cur.execute("""
            SELECT OBJECT_SCHEMA_NAME(ic.object_id) AS schema_name,
                   OBJECT_NAME(ic.object_id) AS table_name,
                   c.name AS column_name
            FROM sys.identity_columns ic
            JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            ORDER BY 1, 2
        """)
        identity_tables = dest_cur.fetchall()
        if not identity_tables:
            self._log("No identity columns found on destination.", logging.INFO, context)
            return
        for schema, table, col in identity_tables:
            schema = (schema or "dbo").strip()
            table = (table or "").strip()
            col = (col or "").strip()
            if not table:
                continue
            full_name = f"{schema}.{table}"
            quoted_table = f"[{schema}].[{table}]"
            try:
                dest_cur.execute("SELECT IDENT_CURRENT(?)", (full_name,))
                row = dest_cur.fetchone()
                ident_current = row[0] if row and row[0] is not None else None
                try:
                    dest_cur.execute(f"SELECT MAX([{col}]) FROM {quoted_table}")
                    max_parent = dest_cur.fetchone()[0]
                except Exception:
                    max_parent = None
                max_parent = max_parent if max_parent is not None else 0
                dest_cur.execute("""
                    SELECT OBJECT_SCHEMA_NAME(fk.parent_object_id),
                           OBJECT_NAME(fk.parent_object_id),
                           COL_NAME(fkc.parent_object_id, fkc.parent_column_id)
                    FROM sys.foreign_keys fk
                    JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
                    WHERE fkc.referenced_object_id = OBJECT_ID(?)
                      AND COL_NAME(fkc.referenced_object_id, fkc.referenced_column_id) = ?
                """, (full_name, col))
                child_rows = dest_cur.fetchall()
                max_children = {}
                for child_schema, child_table, child_col in (child_rows or []):
                    if not child_table or not child_col:
                        continue
                    try:
                        child_quoted = f"[{child_schema or 'dbo'}].[{child_table}]"
                        dest_cur.execute(f"SELECT MAX([{child_col}]) FROM {child_quoted}")
                        r = dest_cur.fetchone()
                        mc = r[0] if r and r[0] is not None else 0
                        max_children[f"{child_schema or 'dbo'}.{child_table}"] = mc
                    except Exception:
                        pass
                max_in_children = max(max_children.values()) if max_children else 0
                reseed_to = max((ident_current or 0), max_parent, max_in_children)
                if (ident_current is None and reseed_to > 0) or (ident_current is not None and ident_current < reseed_to):
                    result = {
                        "type": "identity_reseed",
                        "table": full_name,
                        "schema_table": full_name,
                        "ident_current": ident_current,
                        "max_parent": max_parent,
                        "max_children": max_children,
                        "reseed_to": reseed_to,
                    }
                    result_key = f"identity_check:{full_name}"
                    self.validation_results[result_key] = result
                    diff_msg = f"IDENT={ident_current or 'NULL'}, reseed to >={reseed_to:,}"
                    if max_children:
                        diff_msg += " (child max: " + ", ".join(f"{t}={v:,}" for t, v in max_children.items()) + ")"
                    def add_identity_result():
                        try:
                            item = self.results_tree.insert("", tk.END, text=full_name,
                                                           values=("Identity reseed", str(dest_db), "—", "—", "Reseed (warn)", diff_msg[:180]),
                                                           tags=(result_key,))
                            self.all_tree_items.append(item)
                        except Exception:
                            pass
                    self.frame.after(0, add_identity_result)
                    self._log(f"  [WARN] {full_name}: identity current {ident_current}, max child/self {reseed_to}; reseed to >= {reseed_to}", logging.WARNING, context)
            except Exception as e:
                self._log(f"  Identity check failed for {full_name}: {e}", logging.DEBUG, context)

