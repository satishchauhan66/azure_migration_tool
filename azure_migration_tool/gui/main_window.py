# Author: S@tish Chauhan

"""
Main application window with tabbed interface.
"""

import tkinter as tk
from tkinter import ttk, messagebox
from pathlib import Path
import sys
import os
import threading
import webbrowser

# Add parent directories to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

# Tab classes are imported lazily when each tab is first selected (see _on_tab_changed).

# Import log console
try:
    from gui.utils.log_console import show_log_console, log_to_console
    LOG_CONSOLE_AVAILABLE = True
except ImportError:
    LOG_CONSOLE_AVAILABLE = False
    show_log_console = None
    log_to_console = None

# Import driver utilities
try:
    from utils.driver_utils import (
        check_sql_server_odbc_driver,
        check_all_dependencies,
        install_odbc_via_powershell,
        get_manual_install_instructions,
        download_odbc_driver,
        install_odbc_driver_elevated,
    )
    DRIVER_UTILS_AVAILABLE = True
except ImportError:
    DRIVER_UTILS_AVAILABLE = False


class MainWindow:
    """Main application window."""
    
    def __init__(self, root):
        self.root = root
        try:
            from gui.utils.messagebox_front import install_dialog_frontmost

            install_dialog_frontmost(root)
        except ImportError:
            try:
                from azure_migration_tool.gui.utils.messagebox_front import (
                    install_dialog_frontmost,
                )

                install_dialog_frontmost(root)
            except ImportError:
                pass
        self.root.title("Azure Migration Tool")
        self.root.geometry("1200x800")
        self.root.minsize(1000, 600)
        
        # Set application icon (if available)
        try:
            # You can add an icon file later
            pass
        except:
            pass
        
        # Create SHARED connection variables across all tabs
        # Source connection
        self.shared_src_server = tk.StringVar()
        self.shared_src_db = tk.StringVar()
        self.shared_src_auth = tk.StringVar(value="entra_mfa")
        self.shared_src_user = tk.StringVar()
        self.shared_src_password = tk.StringVar()
        self.shared_src_db_type = tk.StringVar(value="sqlserver")
        self.shared_src_port = tk.StringVar(value="1433")
        self.shared_src_schema = tk.StringVar(value="")
        
        # Destination connection
        self.shared_dest_server = tk.StringVar()
        self.shared_dest_db = tk.StringVar()
        self.shared_dest_auth = tk.StringVar(value="entra_mfa")
        self.shared_dest_user = tk.StringVar()
        self.shared_dest_password = tk.StringVar()
        self.shared_dest_db_type = tk.StringVar(value="sqlserver")
        self.shared_dest_port = tk.StringVar(value="1433")
        self.shared_dest_schema = tk.StringVar(value="")

        # Azure Blob (.bak <-> Blob) — same vars on every tab that needs them
        try:
            from gui.utils.blob_config import load_blob_settings
        except ImportError:
            from azure_migration_tool.gui.utils.blob_config import load_blob_settings

        _blob_conn, _blob_cont, _blob_auth_mode, _blob_acct_url = load_blob_settings()
        self.shared_blob_connection_string = tk.StringVar(value=_blob_conn)
        self.shared_blob_container = tk.StringVar(value=_blob_cont)
        self.shared_blob_auth_mode = tk.StringVar(value=_blob_auth_mode or "connection_string")
        self.shared_blob_account_url = tk.StringVar(value=_blob_acct_url)
        
        # Create menu bar
        self._create_menu()
        
        # Lazy-loaded tabs: create content only when tab is first selected
        # Order: Projects, Backup & Restore, Full Migration, Schema Backup/Migration, ...
        # ADF Migration, Data Migration, and (single) MI PITR Restore live under the Tools
        # menu as separate windows. IDENTITY (CDC) is under Tools > Experiments (POC).
        self._project_path = None
        self._poc_experiment_tabs = []  # tab instances opened from Experiments menu (for set_project_path)
        self._num_main_tabs = 8
        self._tab_created = {i: False for i in range(self._num_main_tabs)}
        self._tab_instances = {}
        self._tab_labels = [
            "Projects",
            "Backup & Restore",
            "Full Migration",
            "Schema Backup/Migration",
            "Schema Validation",
            "Data Validation",
            "BCP Migration",
            "MI PITR Bulk Restore",
        ]
        
        # Create notebook (tabs)
        self.notebook = ttk.Notebook(self.root)
        self.notebook.pack(fill=tk.BOTH, expand=True, padx=5, pady=5)
        
        # Add placeholder frames (one per tab)
        self._tab_placeholders = []
        for i in range(self._num_main_tabs):
            ph = ttk.Frame(self.notebook)
            lbl = tk.Label(ph, text="Loading...", font=("Arial", 10), fg="gray")
            lbl.pack(expand=True, pady=50)
            self._tab_placeholders.append(ph)
            self.notebook.add(ph, text=self._tab_labels[i])
        
        self.notebook.bind("<<NotebookTabChanged>>", self._on_tab_changed)
        
        # Check for required drivers on startup (after window is shown)
        self.root.after(500, self._check_drivers_on_startup)
        
        # Handle window close - cleanup Spark and other resources
        self.root.protocol("WM_DELETE_WINDOW", self._on_closing)
        
        # Status bar
        self.status_bar = tk.Label(
            self.root,
            text="Ready",
            bd=1,
            relief=tk.SUNKEN,
            anchor=tk.W,
            padx=5
        )
        self.status_bar.pack(side=tk.BOTTOM, fill=tk.X)
        
        # Center window
        self._center_window()
        
        # Show welcome once for new users (after a short delay so window is visible)
        self.root.after(800, self._maybe_show_welcome)

        self._staged_update_version: str | None = None
        self._staged_update_setup: Path | None = None

        # Restore a previously downloaded build (silent update applies on exit)
        self.root.after(1200, self._restore_staged_update_from_disk)

        # Check GitHub for a newer build (background download; no modal prompts)
        if not os.environ.get("AZURE_MIGRATION_TOOL_SKIP_UPDATE_CHECK"):
            self.root.after(3000, lambda: self._check_for_updates_async(interactive=False))

        self._mcp_url: str | None = None
        self.root.after(1200, self._start_mcp_server_on_launch)
    
    def _on_tab_changed(self, event=None):
        """Create tab content when a tab is selected for the first time."""
        try:
            idx = self.notebook.index(self.notebook.select())
        except Exception:
            return
        if idx is None or idx < 0 or idx >= self._num_main_tabs:
            return
        if not self._tab_created.get(idx, False):
            self._ensure_tab_created(idx)
        # Schema Validation (4): copy source/dest from Schema Backup/Migration (3) if filled in
        if idx == 4:
            schema_tab = self._tab_instances.get(3)
            if schema_tab and hasattr(schema_tab, "sync_connections_to_validation"):
                schema_tab.sync_connections_to_validation()
        # Data Validation (5) and Schema Validation (4) share db_type/port/schema via main_window vars
        if idx in (4, 5):
            self._refresh_validation_connection_widgets(idx)
    
    def _refresh_validation_connection_widgets(self, idx: int) -> None:
        """Reload ConnectionWidget db_type/port/schema UI after tab switch (shared StringVars)."""
        tab = self._tab_instances.get(idx)
        if tab is None:
            return
        for attr in ("src_connection_widget", "dest_connection_widget"):
            widget = getattr(tab, attr, None)
            if widget is None:
                continue
            refresh = getattr(widget, "refresh_from_shared_vars", None)
            if callable(refresh):
                try:
                    refresh()
                except Exception:
                    pass

    def _ensure_tab_created(self, idx):
        """Create the tab at index idx if not yet created; put real content inside placeholder (no forget/insert)."""
        if self._tab_created.get(idx, False):
            tab = self._tab_instances.get(idx)
            if tab is not None:
                return tab
        # Map index to (module_path, class_name); try azure_migration_tool first, then gui for path compatibility
        # ADF Pipeline / IDENTITY (CDC): Tools > Experiments (POC)
        tab_specs = [
            ("azure_migration_tool.gui.tabs.project_tab", "ProjectTab"),
            ("azure_migration_tool.gui.tabs.backup_restore_tab", "BackupRestoreTab"),
            ("azure_migration_tool.gui.tabs.full_migration_tab", "FullMigrationTab"),
            ("azure_migration_tool.gui.tabs.schema_tab", "SchemaTab"),
            ("azure_migration_tool.gui.tabs.schema_validation_tab", "SchemaValidationTab"),
            ("azure_migration_tool.gui.tabs.data_validation_tab", "DataValidationTab"),
            ("azure_migration_tool.gui.tabs.bcp_tab", "BcpTab"),
            ("azure_migration_tool.gui.tabs.mi_pitr_bulk_restore_tab", "MiPitrBulkRestoreTab"),
        ]
        mod_name, class_name = tab_specs[idx]
        try:
            try:
                mod = __import__(mod_name, fromlist=[class_name])
            except ImportError:
                # Fallback when run from inside azure_migration_tool (e.g. gui is on path)
                short_name = "gui.tabs." + mod_name.split(".tabs.")[-1]
                mod = __import__(short_name, fromlist=[class_name])
            cls = getattr(mod, class_name)
            # Build tab inside the existing placeholder so we never call notebook.forget/insert
            # (avoids TclError: Slave index out of bounds on some Tk/ttk versions)
            placeholder = self._tab_placeholders[idx]
            # Clear "Loading..." label first; then create tab (so we don't destroy tab.frame)
            for child in placeholder.winfo_children():
                child.destroy()
            tab = cls(placeholder, self)
            self._tab_instances[idx] = tab
            self._tab_created[idx] = True
            tab.frame.pack(fill=tk.BOTH, expand=True)
            # Propagate project path if set
            if hasattr(self, "_project_path") and self._project_path and hasattr(tab, "set_project_path"):
                tab.set_project_path(self._project_path)
            return tab
        except Exception as e:
            import traceback
            traceback.print_exc()
            return None
        
    def _maybe_show_welcome(self):
        """Show a short welcome / getting started message once per user."""
        try:
            welcome_dir = os.path.join(os.environ.get("APPDATA", os.path.expanduser("~")), "AzureMigrationTool")
            flag_file = os.path.join(welcome_dir, "welcome_shown")
            if os.path.exists(flag_file):
                return
            msg = (
                "Welcome to Azure Migration Tool.\n\n"
                "To get started:\n"
                "1. Create or open a project (Projects tab).\n"
                "2. Go to the \"Full Migration\" tab.\n"
                "3. Enter your source and destination database details.\n"
                "4. Click Run to migrate.\n\n"
                "Need help? Use Help > About or Tools > Check what's installed.\n\n"
                "ADF migration, Data migration, and MI PITR Restore: see the Tools menu.\n"
                "POC features: Tools > Experiments (POC) — IDENTITY (CDC)."
            )
            messagebox.showinfo("Getting started", msg)
            os.makedirs(welcome_dir, exist_ok=True)
            with open(flag_file, "w") as f:
                f.write("1")
        except Exception:
            pass
    
    def _create_menu(self):
        """Create menu bar."""
        menubar = tk.Menu(self.root)
        self.root.config(menu=menubar)
        
        # File menu
        file_menu = tk.Menu(menubar, tearoff=0)
        menubar.add_cascade(label="File", menu=file_menu)
        file_menu.add_command(label="New Project...", command=self._new_project)
        file_menu.add_command(label="Open Project...", command=self._open_project)
        file_menu.add_separator()
        file_menu.add_command(label="Exit", command=self.root.quit)
        
        # View menu
        view_menu = tk.Menu(menubar, tearoff=0)
        menubar.add_cascade(label="View", menu=view_menu)
        view_menu.add_command(label="Technical log (Ctrl+L)", command=self._show_log_console, accelerator="Ctrl+L")
        
        # Bind keyboard shortcut
        self.root.bind("<Control-l>", lambda e: self._show_log_console())
        self.root.bind("<Control-L>", lambda e: self._show_log_console())
        
        # Tools menu
        tools_menu = tk.Menu(menubar, tearoff=0)
        menubar.add_cascade(label="Tools", menu=tools_menu)
        tools_menu.add_command(label="Check what's installed...", command=self._show_dependency_check)
        tools_menu.add_command(label="Install database driver...", command=self._install_odbc_driver)
        tools_menu.add_command(label="Prerequisites (multi-DB)...", command=self._open_prerequisites_tool)
        tools_menu.add_command(
            label="Scheduled Migration Control Panel…",
            command=self._open_scheduled_migration_control,
        )
        tools_menu.add_command(
            label="Database users (multi-DB)...",
            command=self._open_database_users_tool,
        )
        tools_menu.add_command(
            label="Transaction CDC sync...",
            command=self._open_transaction_cdc_sync,
        )
        tools_menu.add_separator()
        tools_menu.add_command(label="ADF Migration...", command=self._open_adf_migration)
        tools_menu.add_command(label="Data Migration...", command=self._open_data_migration)
        tools_menu.add_command(label="MySQL logical migration...", command=self._open_mydumper_tool)
        tools_menu.add_command(label="MI PITR Restore...", command=self._open_mi_pitr_restore)
        tools_menu.add_command(label="Local Backup (multiple DBs)...", command=self._open_local_backup_bulk)
        tools_menu.add_command(
            label="Restore from Blob (multiple DBs)...",
            command=self._open_restore_from_blob_bulk,
        )
        tools_menu.add_command(
            label="AgentOps — Run history...",
            command=self._open_agent_ops_dashboard,
        )
        tools_menu.add_command(
            label="Agent Workflow (backup → blob → restore)...",
            command=self._open_agent_workflow,
        )
        tools_menu.add_command(label="Copy agent MCP URL", command=self._copy_mcp_url)
        tools_menu.add_separator()
        tools_menu.add_command(label="Legacy Data Validation...", command=self._open_legacy_data_window)
        tools_menu.add_command(label="Compare DB2 (Schema)...", command=self._open_compare_db2_window)
        tools_menu.add_separator()
        experiments_menu = tk.Menu(tools_menu, tearoff=0)
        tools_menu.add_cascade(label="Experiments (POC)", menu=experiments_menu)
        experiments_menu.add_command(
            label="IDENTITY (CDC)...",
            command=self._open_identity_cdc_experiment,
        )
        tools_menu.add_separator()
        tools_menu.add_command(label="Organization setup...", command=self._show_settings)
        
        # Help menu
        help_menu = tk.Menu(menubar, tearoff=0)
        menubar.add_cascade(label="Help", menu=help_menu)
        help_menu.add_command(label="Getting started", command=lambda: messagebox.showinfo("Getting started", 
            "1. Create or open a project (Projects tab).\n2. Go to Full Migration tab.\n3. Enter source and destination databases.\n4. Click Run."))
        help_menu.add_command(label="Check for updates...", command=lambda: self._check_for_updates_async(interactive=True))
        help_menu.add_command(label="About", command=self._show_about)
        
    def _new_project(self):
        """Create a new project."""
        self._ensure_tab_created(0)
        self.notebook.select(0)
        tab = self._tab_instances.get(0)
        if tab and hasattr(tab, "create_new_project"):
            tab.create_new_project()
        
    def _open_project(self):
        """Open an existing project."""
        self._ensure_tab_created(0)
        self.notebook.select(0)
        tab = self._tab_instances.get(0)
        if tab and hasattr(tab, "browse_project"):
            tab.browse_project()
        
    def _show_settings(self):
        """One-time organization setup wizard."""
        try:
            from gui.dialogs.organization_setup_wizard import open_organization_setup_wizard
        except ImportError:
            from azure_migration_tool.gui.dialogs.organization_setup_wizard import (
                open_organization_setup_wizard,
            )
        open_organization_setup_wizard(self)

    def _open_legacy_data_window(self):
        """Open Legacy Data Validation in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.legacy_data_validation_tab",
            "LegacyDataValidationTab",
            "Legacy Data Validation",
        )

    def _open_compare_db2_window(self):
        """Open Compare DB2 (Schema) in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.legacy_schema_validation_tab",
            "LegacySchemaValidationTab",
            "Compare DB2 (Schema)",
        )

    def _open_adf_migration(self):
        """Open ADF Migration in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.adf_trigger_tab",
            "ADFTriggerTab",
            "ADF Migration",
        )

    def _open_data_migration(self):
        """Open Data Migration in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.data_migration_tab",
            "DataMigrationTab",
            "Data Migration",
        )

    def _open_mydumper_tool(self):
        """Open Mydumper / Myloader in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.mydumper_tab",
            "MydumperTab",
            "MySQL logical migration",
        )

    def _open_mi_pitr_restore(self):
        """Open MI PITR Restore (single database) in a separate window (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.mi_pitr_restore_tab",
            "MiPitrRestoreTab",
            "MI PITR Restore",
        )

    def _open_local_backup_bulk(self):
        """Open Local Backup for multiple databases (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.local_backup_bulk_tool_tab",
            "LocalBackupBulkToolTab",
            "Local Backup (multiple databases)",
        )

    def _open_prerequisites_tool(self):
        """Open multi-DB prerequisite checks (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.prerequisites_tool_tab",
            "PrerequisitesToolTab",
            "Prerequisites (multi-DB)",
        )

    def _open_scheduled_migration_control(self):
        """Daily remigration schedule (Windows Task Scheduler)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.scheduled_migration_control_tab",
            "ScheduledMigrationControlTab",
            "Scheduled Migration Control Panel",
        )

    def _open_database_users_tool(self):
        """Extract database users/roles from SQL Server, Azure MI, and DB2."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.database_users_tool_tab",
            "DatabaseUsersToolTab",
            "Database users (multi-DB)",
        )

    def _open_transaction_cdc_sync(self):
        """Transactional replication / CDC sync (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.transaction_cdc_sync_tab",
            "TransactionCdcSyncTab",
            "Transaction CDC sync",
        )

    def _open_restore_from_blob_bulk(self):
        """Open Restore from Blob for multiple databases (Tools menu)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.restore_from_blob_bulk_tool_tab",
            "RestoreFromBlobBulkToolTab",
            "Restore from Blob (multiple databases)",
        )

    def _open_agent_ops_dashboard(self, auto_refresh: bool = False):
        """AgentOps run history dashboard (Tools menu)."""
        if auto_refresh:
            self._pending_agent_ops_auto_refresh = True
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.agent_ops_dashboard_tab",
            "AgentOpsDashboardTab",
            "AgentOps — Run history",
        )

    def _open_agent_workflow(self, prerequisite_configs=None):
        """Open headless worker job tester (Tools menu)."""
        if prerequisite_configs is not None:
            self._pending_prerequisite_agent_configs = list(prerequisite_configs)
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.agent_workflow_tool_tab",
            "AgentWorkflowToolTab",
            "Agent Workflow",
        )

    def _start_mcp_server_on_launch(self) -> None:
        try:
            from src.utils.mcp_autostart import start_mcp_background
        except ImportError:
            try:
                from azure_migration_tool.src.utils.mcp_autostart import start_mcp_background
            except ImportError:
                return
        url, err = start_mcp_background()
        if url:
            self._mcp_url = url
            self.update_status(f"Agent MCP listening — {url}")

    def _copy_mcp_url(self) -> None:
        if not self._mcp_url:
            messagebox.showinfo(
                "Agent MCP",
                "MCP is not running.\n\n"
                "Install: pip install -r azure_migration_tool/requirements-mcp.txt\n"
                "Or set AZURE_MIGRATION_TOOL_DISABLE_MCP=1 to turn off auto-start.",
            )
            return
        self.root.clipboard_clear()
        self.root.clipboard_append(self._mcp_url)
        messagebox.showinfo("Agent MCP", f"Copied to clipboard:\n\n{self._mcp_url}")

    def _open_identity_cdc_experiment(self):
        """Open IDENTITY (CDC) in a separate window (Tools > Experiments POC)."""
        self._open_tool_window(
            "azure_migration_tool.gui.tabs.identity_cdc_tab",
            "IdentityCDCTab",
            "IDENTITY (CDC) [POC]",
            poc_experiment=True,
        )

    def _unregister_poc_experiment_tab(self, tab):
        try:
            self._poc_experiment_tabs.remove(tab)
        except ValueError:
            pass

    def notify_poc_experiment_tabs_project_path(self, project_path):
        """When a project is loaded, update any open Experiments (POC) windows."""
        self._project_path = project_path
        for tab in list(self._poc_experiment_tabs):
            if tab is not None and hasattr(tab, "set_project_path"):
                try:
                    tab.set_project_path(project_path)
                except Exception:
                    pass

    def _open_tool_window(self, mod_name, class_name, title, poc_experiment=False):
        """Open a tab class in a new Toplevel window."""
        try:
            try:
                mod = __import__(mod_name, fromlist=[class_name])
            except ImportError:
                short_name = "gui.tabs." + mod_name.split(".tabs.")[-1]
                mod = __import__(short_name, fromlist=[class_name])
            cls = getattr(mod, class_name)
            win = tk.Toplevel(self.root)
            win.title(title)
            win.geometry("1000x700")
            win.minsize(800, 500)
            placeholder = ttk.Frame(win)
            placeholder.pack(fill=tk.BOTH, expand=True, padx=5, pady=5)
            tab = cls(placeholder, self)
            tab.frame.pack(fill=tk.BOTH, expand=True)
            if class_name == "AgentOpsDashboardTab":
                self._agent_ops_tab = tab
            if hasattr(self, "_project_path") and self._project_path and hasattr(tab, "set_project_path"):
                tab.set_project_path(self._project_path)
            if poc_experiment:
                self._poc_experiment_tabs.append(tab)

                def _on_destroy(event):
                    if event.widget == win:
                        self._unregister_poc_experiment_tab(tab)

                win.bind("<Destroy>", _on_destroy)
        except Exception as e:
            messagebox.showerror("Error", f"Could not open {title}: {e}")
    
    def _show_log_console(self):
        """Show the streaming log console window."""
        if LOG_CONSOLE_AVAILABLE and show_log_console:
            show_log_console(self.root)
        else:
            messagebox.showerror("Error", "Log Console module not available.")
        
    def _get_app_version(self) -> str:
        try:
            from azure_migration_tool import __version__
            return __version__
        except ImportError:
            return "1.0"

    def _import_app_update(self):
        try:
            from src.utils import app_update as mod
        except ImportError:
            from azure_migration_tool.src.utils import app_update as mod
        return mod

    def _restore_staged_update_from_disk(self) -> None:
        mod = self._import_app_update()
        if mod.running_exe_path() is None:
            return
        ready = mod.get_ready_staged_setup(self._get_app_version())
        if ready:
            self._register_staged_update(ready[0], ready[1])
            self.update_status(f"Update v{ready[0]} ready — use Help > Check for updates to install.")
            if mod.should_prompt_for_update(
                mod.UpdateInfo(
                    current_version=self._get_app_version(),
                    latest_version=ready[0],
                    release_page_url="",
                    portable_download_url=None,
                    setup_download_url="https://example.com",
                    release_notes="",
                )
            ):
                self.root.after(2000, lambda: self._prompt_install_ready_update(ready[0]))

    def _register_staged_update(self, version: str, setup_path: Path) -> None:
        self._staged_update_version = version
        self._staged_update_setup = Path(setup_path)

    def _on_update_download_progress(self, downloaded: int, total: int) -> None:
        if total > 0:
            pct = min(100, int(downloaded * 100 / total))
            message = f"Downloading update in background… {pct}%"
        else:
            message = "Downloading update in background…"
        self.root.after(0, lambda m=message: self.update_status(m))

    def _on_staged_update_ready(self, version: str, setup_path: Path) -> None:
        self._register_staged_update(version, setup_path)
        self.update_status(f"Update v{version} downloaded (NSIS setup).")
        mod = self._import_app_update()
        if mod.auto_restart_after_download():
            self.root.after(1500, self._install_staged_update_now)
            return
        self._prompt_install_ready_update(version)

    def _start_background_download(self, info) -> None:
        def worker() -> None:
            mod = self._import_app_update()
            try:
                path = mod.download_and_stage_update(
                    info,
                    progress_callback=self._on_update_download_progress,
                )
                self.root.after(
                    0,
                    lambda: self._on_staged_update_ready(info.latest_version, path),
                )
            except Exception as exc:
                if info.release_page_url:
                    self.root.after(
                        0,
                        lambda: self.update_status(f"Background update failed: {exc}"),
                    )

        threading.Thread(target=worker, daemon=True).start()

    def _prompt_install_ready_update(self, version: str) -> None:
        """Ask user to run the NSIS setup downloaded from GitHub Releases."""
        current = self._get_app_version()
        detail = (
            f"Version {version} is ready (you have {current}).\n\n"
            "The setup installer was downloaded from GitHub Releases.\n"
            "Run setup now? This app will close; setup will upgrade your installation."
        )
        if messagebox.askyesno("Update ready to install", detail, icon="info"):
            self._install_staged_update_now()
        else:
            self.update_status(
                f"Update v{version} downloaded — use Help > Check for updates when ready."
            )

    def _install_staged_update_now(self) -> None:
        mod = self._import_app_update()
        if self._staged_update_setup is None:
            ready = mod.get_ready_staged_setup(self._get_app_version())
            if ready:
                self._register_staged_update(ready[0], ready[1])
        if self._staged_update_setup is None:
            messagebox.showerror("Update", "No downloaded setup found.")
            return
        try:
            mod.launch_staged_installer(self._staged_update_setup)
            try:
                self._cleanup_spark()
            except Exception:
                pass
            self.root.quit()
            self.root.destroy()
            os._exit(0)
        except Exception as exc:
            messagebox.showerror("Update", f"Could not start install:\n{exc}")

    def _check_for_updates_async(self, interactive: bool = False) -> None:
        """Fetch latest GitHub release; silent background download when possible."""
        current = self._get_app_version()

        def worker() -> None:
            mod = self._import_app_update()
            info = mod.check_for_update(current, repo=mod.resolve_github_repo())
            if info is None:
                if interactive:
                    self.root.after(
                        0,
                        lambda: messagebox.showerror(
                            "Update check",
                            "Could not reach GitHub to check for updates.\n\n"
                            "Check your network connection, or open Releases in your browser later.",
                        ),
                    )
                return

            if interactive:
                if info.is_update_available:
                    self.root.after(0, lambda: self._prompt_update(info))
                else:
                    self.root.after(
                        0,
                        lambda: messagebox.showinfo(
                            "No updates",
                            f"You are running the latest release (v{current}).",
                        ),
                    )
                return

            if not mod.auto_update_allowed():
                return

            ready = mod.get_ready_staged_setup(current)
            if ready:
                if mod.should_prompt_for_update(info):
                    self.root.after(
                        0,
                        lambda r=ready: self._on_staged_update_ready(r[0], r[1]),
                    )
                else:
                    self.root.after(
                        0,
                        lambda r=ready: self._register_staged_update(r[0], r[1]),
                    )
                return

            if not mod.should_silent_download(info):
                if mod.should_prompt_for_update(info):
                    self.root.after(0, lambda: self._prompt_update_available_download(info))
                return

            self.root.after(
                0,
                lambda: self.update_status(
                    f"Downloading v{info.latest_version} from GitHub Releases…"
                ),
            )
            try:
                path = mod.download_and_stage_update(
                    info,
                    progress_callback=self._on_update_download_progress,
                )
                self.root.after(
                    0,
                    lambda: self._on_staged_update_ready(info.latest_version, path),
                )
            except Exception:
                if mod.should_prompt_for_update(info):
                    self.root.after(0, lambda: self._prompt_update_available_download(info))

        threading.Thread(target=worker, daemon=True).start()

    def _prompt_update_available_download(self, info) -> None:
        """Startup notification when a newer release exists but is not downloaded yet."""
        mod = self._import_app_update()
        notes = f"\n\n{info.release_notes}" if info.release_notes else ""
        if info.can_download_in_app and mod.running_exe_path() is not None:
            message = (
                f"Version {info.latest_version} is available "
                f"(you have {info.current_version}).{notes}\n\n"
                "Download the NSIS setup from GitHub Releases and run it from this app?"
            )
        else:
            message = (
                f"Version {info.latest_version} is available "
                f"(you have {info.current_version}).{notes}\n\n"
                "Open the releases page in your browser?"
            )
        choice = messagebox.askyesnocancel("Update available", message, icon="info")
        if choice is True:
            if info.can_download_in_app and mod.running_exe_path() is not None:
                self.update_status("Downloading update…")
                self._start_background_download(info)
            else:
                url = info.download_url or info.release_page_url
                try:
                    webbrowser.open(url)
                except Exception as exc:
                    messagebox.showerror("Update", f"Could not open browser:\n{exc}")
        elif choice is False:
            mod.write_dismissed_update_version(info.latest_version)

    def _prompt_update(self, info) -> None:
        """Manual Help > Check for updates."""
        mod = self._import_app_update()
        ready = mod.get_ready_staged_setup(info.current_version)
        if ready and ready[0] == info.latest_version:
            self._register_staged_update(ready[0], ready[1])
            self._prompt_install_ready_update(ready[0])
            return

        notes = f"\n\n{info.release_notes}" if info.release_notes else ""
        releases_url = info.release_page_url or (
            f"https://github.com/{mod.resolve_github_repo()}/releases"
        )
        if info.can_download_in_app and mod.running_exe_path() is not None:
            message = (
                f"Version {info.latest_version} is available "
                f"(you have {info.current_version}).{notes}\n\n"
                "Yes — download the NSIS setup and install from this app\n"
                "No — skip this version\n"
                "Cancel — open releases page in browser"
            )
        else:
            message = (
                f"Version {info.latest_version} is available "
                f"(you have {info.current_version}).{notes}\n\n"
                "Open the download page in your browser?"
            )

        choice = messagebox.askyesnocancel("Update available", message, icon="info")
        if choice is True:
            if info.can_download_in_app and mod.running_exe_path() is not None:
                self.update_status("Downloading update from GitHub Releases…")
                self._start_background_download(info)
            else:
                try:
                    webbrowser.open(info.download_url or releases_url)
                except Exception as exc:
                    messagebox.showerror("Update", f"Could not open browser:\n{exc}")
        elif choice is False:
            mod.write_dismissed_update_version(info.latest_version)
        elif choice is None and info.can_download_in_app and mod.running_exe_path() is not None:
            try:
                webbrowser.open(releases_url)
            except Exception as exc:
                messagebox.showerror("Update", f"Could not open browser:\n{exc}")
        elif choice is None:
            try:
                webbrowser.open(info.download_url or releases_url)
            except Exception as exc:
                messagebox.showerror("Update", f"Could not open browser:\n{exc}")

    def _show_about(self):
        """Show about dialog."""
        __version__ = self._get_app_version()
        about_text = f"""Azure Migration Tool v{__version__}

A comprehensive tool for SQL Server/Azure SQL migrations.

Features:
• Schema Backup and Migration
• Data Migration with Auto-tuning
• Data Validation (Row Comparison)
• Schema Validation
"""
        messagebox.showinfo("About", about_text)
        
    def _center_window(self):
        """Center the window on screen."""
        self.root.update_idletasks()
        width = self.root.winfo_width()
        height = self.root.winfo_height()
        x = (self.root.winfo_screenwidth() // 2) - (width // 2)
        y = (self.root.winfo_screenheight() // 2) - (height // 2)
        self.root.geometry(f'{width}x{height}+{x}+{y}')
    
    def _on_closing(self):
        """Handle application close - cleanup all resources."""
        try:
            # Stop any active Spark sessions
            self._cleanup_spark()
        except Exception as e:
            print(f"Cleanup error: {e}")

        # Destroy all windows and exit
        self.root.quit()
        self.root.destroy()

        # Force exit to kill any remaining background processes
        os._exit(0)
    
    def _cleanup_spark(self):
        """No-op: Legacy validation uses Python-only path (no PySpark). Kept for API compatibility."""
        pass
        
    def update_status(self, message):
        """Update status bar message."""
        self.status_bar.config(text=message)
        self.root.update_idletasks()
    
    def _check_drivers_on_startup(self):
        """Check for required drivers on application startup."""
        if not DRIVER_UTILS_AVAILABLE:
            return
        
        driver_ok, driver_name = check_sql_server_odbc_driver()
        
        if driver_ok:
            self.update_status("Ready — database driver installed.")
        else:
            # Show driver missing dialog
            self._show_driver_missing_dialog()
    
    def _show_driver_missing_dialog(self):
        """Show dialog when ODBC driver is missing."""
        response = messagebox.askyesnocancel(
            "Database driver needed",
            "The tool can't connect to SQL Server yet. It needs a small driver from Microsoft.\n\n"
            "Would you like to install it now?\n\n"
            "Yes — Install automatically (you may need administrator rights)\n"
            "No — Show manual installation instructions\n"
            "Cancel — Continue without it (you won't be able to connect to databases)"
        )
        
        if response is True:
            # Yes - Try automatic installation
            self._install_odbc_driver()
        elif response is False:
            # No - Show manual instructions
            self._show_manual_install_instructions()
        # Cancel - do nothing
    
    def _install_odbc_driver(self):
        """Install ODBC driver with user choice of method."""
        if not DRIVER_UTILS_AVAILABLE:
            messagebox.showerror("Error", "Driver utilities not available!")
            return
        
        # First check if already installed
        driver_ok, driver_name = check_sql_server_odbc_driver()
        if driver_ok:
            messagebox.showinfo("Already Installed", 
                f"ODBC Driver is already installed:\n{driver_name}")
            return
        
        # Ask for installation method
        response = messagebox.askyesno(
            "Install ODBC Driver",
            "Choose installation method:\n\n"
            "Yes: PowerShell automatic install (recommended)\n"
            "No: Download and run installer manually\n\n"
            "Note: Installation requires administrator privileges."
        )
        
        if response:
            # PowerShell install
            self._install_via_powershell()
        else:
            # Download and manual install
            self._download_and_install()
    
    def _install_via_powershell(self):
        """Install ODBC driver via PowerShell."""
        # Create progress dialog
        progress_win = tk.Toplevel(self.root)
        progress_win.title("Installing ODBC Driver")
        progress_win.geometry("400x150")
        progress_win.resizable(False, False)
        progress_win.transient(self.root)
        progress_win.grab_set()
        
        # Center on parent
        progress_win.update_idletasks()
        x = self.root.winfo_x() + (self.root.winfo_width() // 2) - (200)
        y = self.root.winfo_y() + (self.root.winfo_height() // 2) - (75)
        progress_win.geometry(f"+{x}+{y}")
        
        tk.Label(progress_win, text="Installing ODBC Driver 18 for SQL Server...", 
                 font=("Segoe UI", 10)).pack(pady=20)
        tk.Label(progress_win, text="This may take a few minutes.\nA UAC prompt may appear.", 
                 font=("Segoe UI", 9)).pack()
        
        progress = ttk.Progressbar(progress_win, mode='indeterminate', length=300)
        progress.pack(pady=20)
        progress.start(10)
        
        status_label = tk.Label(progress_win, text="Please wait...", font=("Segoe UI", 9))
        status_label.pack()
        
        def run_install():
            try:
                success, message = install_odbc_via_powershell()
                
                self.root.after(0, lambda: self._finish_install(progress_win, success, message))
            except Exception as e:
                self.root.after(0, lambda: self._finish_install(progress_win, False, str(e)))
        
        threading.Thread(target=run_install, daemon=True).start()
    
    def _download_and_install(self):
        """Download ODBC driver and run installer."""
        # Create progress dialog
        progress_win = tk.Toplevel(self.root)
        progress_win.title("Downloading ODBC Driver")
        progress_win.geometry("400x150")
        progress_win.resizable(False, False)
        progress_win.transient(self.root)
        progress_win.grab_set()
        
        # Center on parent
        progress_win.update_idletasks()
        x = self.root.winfo_x() + (self.root.winfo_width() // 2) - (200)
        y = self.root.winfo_y() + (self.root.winfo_height() // 2) - (75)
        progress_win.geometry(f"+{x}+{y}")
        
        tk.Label(progress_win, text="Downloading ODBC Driver 18...", 
                 font=("Segoe UI", 10)).pack(pady=20)
        
        progress = ttk.Progressbar(progress_win, mode='determinate', length=300)
        progress.pack(pady=10)
        
        status_label = tk.Label(progress_win, text="Starting download...", font=("Segoe UI", 9))
        status_label.pack()
        
        def update_progress(downloaded, total):
            if total > 0:
                pct = (downloaded / total) * 100
                self.root.after(0, lambda: progress.configure(value=pct))
                self.root.after(0, lambda: status_label.configure(
                    text=f"Downloaded {downloaded // 1024} KB of {total // 1024} KB"))
        
        def run_download():
            try:
                success, result = download_odbc_driver(progress_callback=update_progress)
                
                if success:
                    # Close progress and run installer
                    self.root.after(0, progress_win.destroy)
                    self.root.after(100, lambda: self._run_installer(result))
                else:
                    self.root.after(0, lambda: self._finish_install(progress_win, False, result))
            except Exception as e:
                self.root.after(0, lambda: self._finish_install(progress_win, False, str(e)))
        
        threading.Thread(target=run_download, daemon=True).start()
    
    def _run_installer(self, msi_path):
        """Run the downloaded MSI installer."""
        response = messagebox.askyesno(
            "Run Installer",
            f"ODBC Driver downloaded to:\n{msi_path}\n\n"
            "Run the installer now?\n\n"
            "Note: A UAC prompt will appear."
        )
        
        if response:
            success, message = install_odbc_driver_elevated(msi_path)
            if success:
                messagebox.showinfo("Installation Started", 
                    message + "\n\nPlease complete the installation wizard,\n"
                    "then restart this application.")
            else:
                messagebox.showerror("Installation Failed", message)
    
    def _finish_install(self, progress_win, success, message):
        """Finish installation and show result."""
        try:
            progress_win.destroy()
        except:
            pass
        
        if success:
            # Verify installation
            driver_ok, driver_name = check_sql_server_odbc_driver()
            if driver_ok:
                messagebox.showinfo("Success", 
                    f"ODBC Driver installed successfully!\n\n"
                    f"Driver: {driver_name}")
                self.update_status("Ready — database driver installed.")
            else:
                messagebox.showinfo("Installation Complete", 
                    message + "\n\nPlease restart the application to use the new driver.")
        else:
            messagebox.showerror("Installation Failed", 
                f"Failed to install ODBC Driver:\n\n{message}\n\n"
                "Please try manual installation.")
            self._show_manual_install_instructions()
    
    def _show_manual_install_instructions(self):
        """Show manual installation instructions."""
        if not DRIVER_UTILS_AVAILABLE:
            instructions = """
Please install Microsoft ODBC Driver 17 or 18 for SQL Server.

Download from:
https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server

Make sure to download the version matching your Python architecture (32-bit or 64-bit).
"""
        else:
            instructions = get_manual_install_instructions()
        
        # Show in a scrollable dialog
        dialog = tk.Toplevel(self.root)
        dialog.title("ODBC Driver Installation Instructions")
        dialog.geometry("600x400")
        dialog.transient(self.root)
        
        text = tk.Text(dialog, wrap=tk.WORD, font=("Consolas", 10))
        text.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
        text.insert(tk.END, instructions)
        text.config(state=tk.DISABLED)
        
        tk.Button(dialog, text="Close", command=dialog.destroy).pack(pady=10)
    
    def _show_dependency_check(self):
        """Show comprehensive dependency check dialog."""
        import platform as plat
        import sys
        
        # Create dialog
        dialog = tk.Toplevel(self.root)
        dialog.title("Dependency Check")
        dialog.geometry("600x500")
        dialog.transient(self.root)
        dialog.grab_set()
        
        # Center on parent
        dialog.update_idletasks()
        x = self.root.winfo_x() + (self.root.winfo_width() // 2) - 300
        y = self.root.winfo_y() + (self.root.winfo_height() // 2) - 250
        dialog.geometry(f"+{x}+{y}")
        
        # Header
        ttk.Label(dialog, text="Dependency Check", font=("Segoe UI", 14, "bold")).pack(pady=10)
        
        # Results frame with scrollbar
        frame = ttk.Frame(dialog)
        frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=5)
        
        text = tk.Text(frame, wrap=tk.WORD, font=("Consolas", 10), state=tk.NORMAL)
        scrollbar = ttk.Scrollbar(frame, orient=tk.VERTICAL, command=text.yview)
        text.configure(yscrollcommand=scrollbar.set)
        
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        text.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        
        # Check dependencies
        lines = []
        lines.append("=" * 50)
        lines.append("SYSTEM INFORMATION")
        lines.append("=" * 50)
        lines.append(f"OS: {plat.system()} {plat.release()}")
        lines.append(f"Architecture: {plat.machine()}")
        lines.append(f"Python: {sys.version.split()[0]}")
        lines.append(f"Running as: {'Executable' if getattr(sys, 'frozen', False) else 'Script'}")
        lines.append("")
        
        lines.append("=" * 50)
        lines.append("CORE DEPENDENCIES")
        lines.append("=" * 50)
        
        missing_deps = []
        
        # Check ODBC Driver
        try:
            from setup.auto_setup import DependencyChecker
            checker = DependencyChecker()
            
            # ODBC
            odbc_ok, odbc_msg = checker.check_odbc_driver()
            if odbc_ok:
                lines.append(f"[OK] ODBC Driver: {odbc_msg}")
            else:
                lines.append(f"[MISSING] ODBC Driver: {odbc_msg}")
                missing_deps.append("ODBC")
            
            # Java
            java_ok, java_msg = checker.check_java()
            if java_ok:
                lines.append(f"[OK] Java: {java_msg}")
            else:
                lines.append(f"[MISSING] Java: {java_msg}")
                missing_deps.append("Java")
            
            # Exe build: Python/PySpark not required (Legacy validation is bundled)
            if getattr(sys, 'frozen', False):
                lines.append("[OK] This build: no system Python or PySpark required")
            
            # PySpark not required (Legacy validation uses Python-only path)
            lines.append("[OK] Legacy validation: Python-only (no PySpark required)")

            try:
                from src.utils.mydumper_tools import mydumper_tool_status
            except ImportError:
                from azure_migration_tool.src.utils.mydumper_tools import mydumper_tool_status
            md_ok, md_msg = mydumper_tool_status()
            try:
                from src.utils.mydumper_tools import migration_tools_ui_status
            except ImportError:
                from azure_migration_tool.src.utils.mydumper_tools import migration_tools_ui_status
            ui_line, _, can_migrate = migration_tools_ui_status()
            if md_ok:
                lines.append(f"[OK] MySQL migration tools: {ui_line}")
            else:
                lines.append(f"[OPTIONAL] MySQL migration (Tools menu): {ui_line}")
            
            # JDBC
            jdbc_ok, jdbc_msg = checker.check_jdbc_drivers()
            if jdbc_ok:
                lines.append(f"[OK] JDBC Drivers: {jdbc_msg}")
            else:
                lines.append(f"[OPTIONAL] JDBC: {jdbc_msg}")
                lines.append("         (Only needed for DB2 source connections)")
        
        except ImportError:
            # Fallback if auto_setup not available
            if DRIVER_UTILS_AVAILABLE:
                driver_ok, driver_name = check_sql_server_odbc_driver()
                if driver_ok:
                    lines.append(f"[OK] ODBC Driver: {driver_name}")
                else:
                    lines.append("[MISSING] ODBC Driver")
                    missing_deps.append("ODBC")
            
            # PySpark not required
            lines.append("[OK] Legacy validation: Python-only (no PySpark required)")
        
        lines.append("")
        
        # Installation instructions
        if missing_deps:
            lines.append("=" * 50)
            lines.append("INSTALLATION INSTRUCTIONS")
            lines.append("=" * 50)
            
            if "ODBC" in missing_deps:
                lines.append("")
                lines.append("ODBC Driver:")
                lines.append("  Download: https://aka.ms/downloadmsodbcsql")
                lines.append("  Or use Tools > Install ODBC Driver")
            
            if "Java" in missing_deps:
                lines.append("")
                lines.append("Java 11+ (for DB2 Compare tabs only):")
                lines.append("  Download: https://adoptium.net/")
                lines.append("  Install and set JAVA_HOME environment variable")
            
            lines.append("")
            lines.append("-" * 50)
            lines.append("NOTE: Legacy Schema/Data Validation uses Python only (no PySpark).")
            lines.append("      DB2 source requires Java + db2jcc4.jar in the drivers folder.")
            lines.append("-" * 50)
        else:
            lines.append("=" * 50)
            lines.append("All dependencies are installed!")
            lines.append("=" * 50)
        
        # Display results
        text.insert(tk.END, "\n".join(lines))
        text.config(state=tk.DISABLED)
        
        # Buttons
        btn_frame = ttk.Frame(dialog)
        btn_frame.pack(pady=10)
        
        if missing_deps:
            ttk.Button(btn_frame, text="Install Missing Dependencies", 
                      command=lambda: self._install_missing_deps(dialog)).pack(side=tk.LEFT, padx=5)
        
        if "ODBC" in missing_deps:
            ttk.Button(btn_frame, text="Install ODBC Only", 
                      command=lambda: [dialog.destroy(), self._install_odbc_driver()]).pack(side=tk.LEFT, padx=5)
        
        ttk.Button(btn_frame, text="Refresh", 
                  command=lambda: [dialog.destroy(), self._show_dependency_check()]).pack(side=tk.LEFT, padx=5)
        
        ttk.Button(btn_frame, text="Close", command=dialog.destroy).pack(side=tk.LEFT, padx=5)
    
    def _install_missing_deps(self, parent_dialog=None):
        """Install all missing dependencies with progress UI."""
        if parent_dialog:
            parent_dialog.destroy()
        
        # Create progress dialog
        progress_win = tk.Toplevel(self.root)
        progress_win.title("Installing Dependencies")
        progress_win.geometry("500x400")
        progress_win.resizable(False, False)
        progress_win.transient(self.root)
        progress_win.grab_set()
        
        # Center on parent
        progress_win.update_idletasks()
        x = self.root.winfo_x() + (self.root.winfo_width() // 2) - 250
        y = self.root.winfo_y() + (self.root.winfo_height() // 2) - 200
        progress_win.geometry(f"+{x}+{y}")
        
        # Header
        ttk.Label(progress_win, text="Installing Dependencies", 
                  font=("Segoe UI", 12, "bold")).pack(pady=10)
        
        # Progress bar
        progress = ttk.Progressbar(progress_win, mode='indeterminate', length=400)
        progress.pack(pady=10)
        progress.start(10)
        
        # Status text
        status_frame = ttk.Frame(progress_win)
        status_frame.pack(fill=tk.BOTH, expand=True, padx=20, pady=10)
        
        status_text = tk.Text(status_frame, wrap=tk.WORD, font=("Consolas", 9), 
                              state=tk.NORMAL, height=15)
        scrollbar = ttk.Scrollbar(status_frame, orient=tk.VERTICAL, command=status_text.yview)
        status_text.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        status_text.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        
        def add_status(msg):
            self.root.after(0, lambda: _update_status(msg))
        
        def _update_status(msg):
            status_text.config(state=tk.NORMAL)
            status_text.insert(tk.END, msg + "\n")
            status_text.see(tk.END)
            status_text.config(state=tk.DISABLED)
        
        def run_install():
            try:
                from setup.auto_setup import DependencyChecker
                checker = DependencyChecker()
                
                add_status("Starting dependency installation...\n")
                
                success, messages = checker.install_all_missing(progress_callback=add_status)
                
                add_status("\n" + "=" * 40)
                if success:
                    add_status("All dependencies installed successfully!")
                else:
                    add_status("Some dependencies could not be installed.")
                    add_status("Please check the messages above.")
                
                self.root.after(0, lambda: finish_install(success))
                
            except Exception as e:
                add_status(f"\nError: {e}")
                self.root.after(0, lambda: finish_install(False))
        
        def finish_install(success):
            progress.stop()
            
            # Add close button
            btn_frame = ttk.Frame(progress_win)
            btn_frame.pack(pady=10)
            
            ttk.Button(btn_frame, text="Check Again", 
                      command=lambda: [progress_win.destroy(), self._show_dependency_check()]).pack(side=tk.LEFT, padx=5)
            ttk.Button(btn_frame, text="Close", 
                      command=progress_win.destroy).pack(side=tk.LEFT, padx=5)
            
            if success:
                self.update_status("Dependencies installed - please restart for full effect")
        
        # Run in background thread
        threading.Thread(target=run_install, daemon=True).start()

