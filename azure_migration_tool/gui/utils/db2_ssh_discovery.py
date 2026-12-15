# Author: Satish Chauhan
"""List DB2 databases via SSH (PuTTY plink / OpenSSH) when JDBC catalog listing is limited."""

from __future__ import annotations

import logging
import os
import re
import shutil
import subprocess
from typing import List, Optional, Sequence

logger = logging.getLogger(__name__)

_DB2_LIST_SHELL_COMMANDS = (
    "db2 list db directory",
    "bash -lc 'db2 list db directory'",
    "bash -lc '. $HOME/sqllib/db2profile 2>/dev/null; db2 list db directory'",
    "bash -lc '. /home/db2inst1/sqllib/db2profile 2>/dev/null; db2 list db directory'",
    "bash -lc 'su - db2inst1 -c \"db2 list db directory\"'",
    "sudo -u db2inst1 -i db2 list db directory",
)


def _find_plink() -> Optional[str]:
    for candidate in (
        os.environ.get("PLINK_PATH", ""),
        r"C:\Program Files\PuTTY\plink.exe",
        r"C:\Program Files (x86)\PuTTY\plink.exe",
    ):
        if candidate and os.path.isfile(candidate):
            return candidate
    return shutil.which("plink")


def _parse_db2_list_db_directory_text(text: str) -> List[str]:
    aliases: List[str] = []
    for line in (text or "").splitlines():
        match = re.search(r"database alias\s*[=:]\s*(\S+)", line, flags=re.I)
        if match:
            aliases.append(match.group(1).strip())
    seen: set[str] = set()
    out: List[str] = []
    for name in aliases:
        key = name.casefold()
        if key not in seen:
            seen.add(key)
            out.append(name)
    return out


def _import_paramiko():
    try:
        import paramiko
    except ImportError:
        import subprocess
        import sys

        subprocess.run(
            [sys.executable, "-m", "pip", "install", "paramiko", "-q"],
            check=False,
            timeout=180,
        )
        import paramiko
    return paramiko


def _load_paramiko_pkey(path: str):
    paramiko = _import_paramiko()
    loaders = (
        getattr(paramiko, "Ed25519Key", None),
        paramiko.RSAKey,
        getattr(paramiko, "ECDSAKey", None),
    )
    for loader in loaders:
        if loader is None:
            continue
        try:
            return loader.from_private_key_file(path)
        except Exception:
            continue
    raise paramiko.SSHException(f"Could not load private key: {path}")


def _paramiko_keyboard_interactive_handler(ssh_password: Optional[str]):
    def handler(_title, _instructions, prompts):
        if not ssh_password:
            return ["" for _ in prompts]
        return [ssh_password for _ in prompts]

    return handler


def _paramiko_connect(
    host: str,
    ssh_user: str,
    *,
    ssh_password: Optional[str] = None,
    ssh_port: int = 22,
    ssh_key_path: Optional[str] = None,
    timeout: int = 90,
):
    paramiko = _import_paramiko()
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    key_files = [ssh_key_path] if ssh_key_path and os.path.isfile(ssh_key_path) else None
    banner_timeout = max(int(timeout), 120)

    try:
        client.connect(
            hostname=host,
            port=ssh_port,
            username=ssh_user,
            password=None,
            key_filename=key_files,
            look_for_keys=True,
            allow_agent=True,
            timeout=timeout,
            auth_timeout=timeout,
            banner_timeout=banner_timeout,
        )
        return client
    except paramiko.AuthenticationException:
        pass

    transport = paramiko.Transport((host, ssh_port))
    transport.banner_timeout = banner_timeout
    transport.set_keepalive(30)
    transport.connect(timeout=timeout)

    if key_files:
        try:
            transport.auth_publickey(ssh_user, _load_paramiko_pkey(key_files[0]))
            client._transport = transport
            return client
        except Exception:
            pass

    try:
        agent = paramiko.Agent()
        for pkey in agent.get_keys():
            try:
                transport.auth_publickey(ssh_user, pkey)
                client._transport = transport
                return client
            except Exception:
                continue
    except Exception:
        pass

    if ssh_password:
        try:
            transport.auth_interactive(
                ssh_user, _paramiko_keyboard_interactive_handler(ssh_password)
            )
            client._transport = transport
            return client
        except Exception:
            pass
        transport.auth_password(ssh_user, ssh_password)
        client._transport = transport
        return client

    raise paramiko.AuthenticationException("SSH authentication failed")


def _paramiko_run_command(
    host: str,
    ssh_user: str,
    command: str,
    *,
    ssh_password: Optional[str] = None,
    ssh_port: int = 22,
    ssh_key_path: Optional[str] = None,
    timeout: int = 90,
) -> str:
    client = _paramiko_connect(
        host,
        ssh_user,
        ssh_password=ssh_password,
        ssh_port=ssh_port,
        ssh_key_path=ssh_key_path,
        timeout=timeout,
    )
    try:
        _stdin, stdout, stderr = client.exec_command(command, timeout=timeout)
        out = stdout.read().decode("utf-8", errors="replace")
        err = stderr.read().decode("utf-8", errors="replace")
        combined = out + ("\n" + err if err else "")
        exit_status = stdout.channel.recv_exit_status()
        if exit_status == 0 or "database alias" in combined.lower():
            return combined
        raise RuntimeError(combined.strip()[:400] or f"SSH exit {exit_status}")
    finally:
        client.close()


def run_ssh_command(
    host: str,
    ssh_user: str,
    command: str,
    *,
    ssh_password: Optional[str] = None,
    ssh_port: int = 22,
    ssh_key_path: Optional[str] = None,
    timeout: int = 90,
) -> str:
    """Run one remote command over SSH (paramiko, then plink, then OpenSSH)."""
    if not host or not ssh_user or not command:
        raise ValueError("SSH host, user, and command are required.")

    errors: List[str] = []

    try:
        return _paramiko_run_command(
            host,
            ssh_user,
            command,
            ssh_password=ssh_password,
            ssh_port=ssh_port,
            ssh_key_path=ssh_key_path,
            timeout=timeout,
        )
    except Exception as exc:
        errors.append(f"paramiko: {exc}")

    plink = _find_plink()
    if plink:
        plink_auth_modes: List[List[str]] = []
        if ssh_key_path and os.path.isfile(ssh_key_path):
            plink_auth_modes.append(["-i", ssh_key_path])
        plink_auth_modes.append(["-agent"])
        if ssh_password:
            plink_auth_modes.append(["-pw", ssh_password])
        for extra in plink_auth_modes:
            args: List[str] = [
                plink,
                "-batch",
                "-ssh",
                f"{ssh_user}@{host}",
                "-P",
                str(ssh_port),
            ]
            args.extend(extra)
            args.append(command)
            try:
                result = subprocess.run(
                    args,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    encoding="utf-8",
                    errors="replace",
                )
                combined = (result.stdout or "") + "\n" + (result.stderr or "")
                if result.returncode == 0 or "database alias" in combined.lower():
                    return combined
                errors.append(f"plink({result.returncode}): {combined.strip()[:240]}")
            except Exception as exc:
                errors.append(f"plink: {exc}")

    ssh_bin = shutil.which("ssh")
    if ssh_bin:
        args = [
            ssh_bin,
            "-p",
            str(ssh_port),
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=accept-new",
            f"{ssh_user}@{host}",
            command,
        ]
        try:
            result = subprocess.run(
                args,
                capture_output=True,
                text=True,
                timeout=timeout,
                encoding="utf-8",
                errors="replace",
            )
            combined = (result.stdout or "") + "\n" + (result.stderr or "")
            if result.returncode == 0 or "database alias" in combined.lower():
                return combined
            errors.append(f"ssh({result.returncode}): {combined.strip()[:240]}")
        except Exception as exc:
            errors.append(f"ssh: {exc}")

    detail = "; ".join(errors) if errors else "no SSH client succeeded"
    raise RuntimeError(f"SSH command failed on {host}: {detail}")


def list_db2_databases_via_ssh(
    host: str,
    ssh_user: str,
    ssh_password: Optional[str] = None,
    *,
    ssh_port: int = 22,
    ssh_key_path: Optional[str] = None,
    timeout: int = 90,
    shell_commands: Sequence[str] = _DB2_LIST_SHELL_COMMANDS,
) -> List[str]:
    """Return database aliases from `db2 list db directory` over SSH."""
    names: List[str] = []
    last_error: Optional[Exception] = None
    for command in shell_commands:
        try:
            text = run_ssh_command(
                host,
                ssh_user,
                command,
                ssh_password=ssh_password,
                ssh_port=ssh_port,
                ssh_key_path=ssh_key_path,
                timeout=timeout,
            )
            parsed = _parse_db2_list_db_directory_text(text)
            if parsed:
                names = parsed
                break
        except Exception as exc:
            last_error = exc
            logger.debug("SSH DB2 list command failed (%s): %s", command, exc)
    if names:
        return names
    if last_error:
        raise last_error
    raise RuntimeError(f"SSH connected but no databases parsed from db2 list db directory on {host}.")


def resolve_ssh_credentials_for_db2_row(row: dict) -> tuple[str, str, int, Optional[str]]:
    """SSH login — defaults to the same user/password as the DB2 row (e.g. gd.sa)."""
    try:
        from gui.utils.server_config import load_saved_servers, get_server_config
    except ImportError:
        from azure_migration_tool.gui.utils.server_config import (
            get_server_config,
            load_saved_servers,
        )

    host = str(row.get("src_server") or row.get("server") or "").strip()
    ssh_user = str(row.get("ssh_user") or "").strip()
    ssh_password = row.get("ssh_password")
    ssh_port = row.get("ssh_port") or 22
    ssh_key_path = row.get("ssh_key_path") or row.get("ssh_ppk_path")
    db2_user = str(row.get("src_user") or row.get("user") or "").strip()

    if not ssh_user or ssh_password in (None, ""):
        label = str(row.get("saved_connection") or row.get("row_label") or "").strip()
        cfg = get_server_config(label) if label else None
        if cfg and (cfg.get("server") or "").strip().casefold() == host.casefold():
            ssh_user = ssh_user or str(cfg.get("ssh_user") or cfg.get("user") or "").strip()
            if ssh_password in (None, ""):
                ssh_password = cfg.get("ssh_password")
                if ssh_password in (None, ""):
                    ssh_password = cfg.get("password")

    if ssh_user and ssh_password not in (None, ""):
        try:
            port = int(ssh_port)
        except (TypeError, ValueError):
            port = 22
        return ssh_user, str(ssh_password), port, ssh_key_path

    if db2_user and row.get("src_password") not in (None, ""):
        try:
            port = int(ssh_port)
        except (TypeError, ValueError):
            port = 22
        return db2_user, str(row.get("src_password") or ""), port, ssh_key_path

    host_key = host.casefold()
    for saved in load_saved_servers():
        if (saved.get("db_type") or "").strip().lower() != "db2":
            continue
        if (saved.get("server") or "").strip().casefold() != host_key:
            continue
        if db2_user and (saved.get("user") or "").strip().casefold() != db2_user.casefold():
            continue
        cand_user = str(saved.get("ssh_user") or saved.get("user") or "").strip()
        cand_pw = saved.get("ssh_password")
        if cand_pw in (None, ""):
            cand_pw = saved.get("password")
        if cand_user and cand_pw not in (None, ""):
            try:
                port = int(saved.get("ssh_port") or ssh_port or 22)
            except (TypeError, ValueError):
                port = 22
            key = saved.get("ssh_key_path") or saved.get("ssh_ppk_path")
            return cand_user, str(cand_pw), port, key

    try:
        port = int(ssh_port)
    except (TypeError, ValueError):
        port = 22
    return (
        ssh_user or db2_user,
        str(ssh_password if ssh_password not in (None, "") else row.get("src_password") or ""),
        port,
        ssh_key_path,
    )