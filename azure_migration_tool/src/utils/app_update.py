# Author: S@tish Ch@uhan

"""Check GitHub Releases and stage the NSIS setup for in-app upgrade (Windows frozen exe)."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional, Tuple

import requests

DEFAULT_GITHUB_REPO = "satishchauhan66/azure_migration_tool"
_GITHUB_API = "https://api.github.com/repos/{repo}/releases/latest"
_USER_AGENT = "AzureMigrationTool-UpdateCheck"
_VERSION_FROM_TAG = re.compile(r"^(?:build/|v)?(.+)$", re.IGNORECASE)
ProgressCallback = Callable[[int, int], None]


@dataclass(frozen=True)
class UpdateInfo:
    """Result of comparing the running app to the latest GitHub release."""

    current_version: str
    latest_version: str
    release_page_url: str
    portable_download_url: Optional[str]
    setup_download_url: Optional[str]
    release_notes: str

    @property
    def download_url(self) -> Optional[str]:
        """NSIS setup installer URL from the release."""
        return self.setup_download_url

    @property
    def is_update_available(self) -> bool:
        return version_tuple(self.latest_version) > version_tuple(self.current_version)

    @property
    def can_download_in_app(self) -> bool:
        """True when the release includes AzureMigrationTool_Setup_*.exe."""
        return bool(self.setup_download_url)


def version_tuple(version: str) -> Tuple[int, ...]:
    """Parse semver-like strings (e.g. 1.2.456, v1.2, build/1.0.1) for ordering."""
    text = (version or "").strip()
    m = _VERSION_FROM_TAG.match(text)
    if m:
        text = m.group(1).strip()
    parts: list[int] = []
    for segment in text.split("."):
        segment = segment.strip()
        if not segment:
            continue
        num = ""
        for ch in segment:
            if ch.isdigit():
                num += ch
            else:
                break
        parts.append(int(num) if num else 0)
    return tuple(parts) if parts else (0,)


def summarize_release_notes_for_user(body: str, max_len: int = 200) -> str:
    """
    Short user-facing blurb only — not the full CI-generated GitHub release body.
    """
    text = (body or "").strip()
    if not text:
        return ""
    lowered = text.lower()
    ci_markers = (
        "workflow run",
        "github latest",
        "actions artifacts",
        "standalone executable",
        "| **version** |",
        "build from `main`",
    )
    if any(marker in lowered for marker in ci_markers):
        return ""
    line = text.splitlines()[0].strip()
    line = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", line)
    line = re.sub(r"`([^`]+)`", r"\1", line)
    if len(line) > max_len:
        line = line[: max_len - 3].rstrip() + "..."
    return line


def normalize_release_version(tag_or_name: str) -> str:
    """Extract a display/compare version from a GitHub tag or release title."""
    text = (tag_or_name or "").strip()
    m = _VERSION_FROM_TAG.match(text)
    if m:
        return m.group(1).strip()
    if text.lower().startswith("v"):
        return text[1:].split("(", 1)[0].strip()
    return text


def _app_data_dir() -> str:
    base = os.environ.get("APPDATA") or os.path.expanduser("~")
    path = os.path.join(base, "AzureMigrationTool")
    os.makedirs(path, exist_ok=True)
    return path


def updates_dir() -> Path:
    path = Path(_app_data_dir()) / "updates"
    path.mkdir(parents=True, exist_ok=True)
    return path


def staged_manifest_path() -> Path:
    return updates_dir() / "staged_update.json"


def dismissed_update_version_path() -> str:
    return os.path.join(_app_data_dir(), "dismissed_update_version.txt")


def read_dismissed_update_version() -> Optional[str]:
    path = dismissed_update_version_path()
    try:
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                value = f.read().strip()
                return value or None
    except OSError:
        pass
    return None


def write_dismissed_update_version(version: str) -> None:
    try:
        with open(dismissed_update_version_path(), "w", encoding="utf-8") as f:
            f.write(version.strip())
    except OSError:
        pass


def _classify_asset_urls(assets: list) -> Tuple[Optional[str], Optional[str]]:
    setup_url: Optional[str] = None
    portable_url: Optional[str] = None
    for asset in assets or []:
        name = (asset.get("name") or "").lower()
        url = asset.get("browser_download_url")
        if not url or not name.endswith(".exe"):
            continue
        if "setup" in name:
            setup_url = url
        elif name.startswith("azuremigrationtool"):
            portable_url = url
    return portable_url, setup_url


def staged_setup_path(version: str) -> Path:
    safe = re.sub(r"[^\w.\-]+", "_", version.strip())
    return updates_dir() / f"AzureMigrationTool_Setup_{safe}.exe"


def read_staged_update() -> Optional[dict]:
    path = staged_manifest_path()
    if not path.is_file():
        return None
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return None
        return data
    except (OSError, json.JSONDecodeError):
        return None


def write_staged_update(version: str, setup_path: Path) -> None:
    payload = {
        "version": version.strip(),
        "exe_path": str(setup_path.resolve()),
        "kind": "setup",
        "downloaded_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(staged_manifest_path(), "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


def clear_staged_update() -> None:
    try:
        staged_manifest_path().unlink(missing_ok=True)
    except OSError:
        pass


def get_ready_staged_setup(current_version: str) -> Optional[Tuple[str, Path]]:
    """Return (version, setup_path) when a newer NSIS setup is already downloaded."""
    data = read_staged_update()
    if not data:
        return None
    version = str(data.get("version") or "").strip()
    exe_raw = str(data.get("exe_path") or "").strip()
    kind = str(data.get("kind") or "setup").strip().lower()
    if kind != "setup":
        return None
    if not version or not exe_raw:
        return None
    if version_tuple(version) <= version_tuple(current_version):
        return None
    setup_path = Path(exe_raw)
    if not setup_path.is_file() or setup_path.stat().st_size < 1024 * 1024:
        return None
    return version, setup_path


def get_ready_staged_exe(current_version: str) -> Optional[Tuple[str, Path]]:
    """Alias for get_ready_staged_setup (NSIS-only in-app updates)."""
    return get_ready_staged_setup(current_version)


def auto_update_allowed() -> bool:
    if os.environ.get("AZURE_MIGRATION_TOOL_SKIP_UPDATE_CHECK"):
        return False
    if os.environ.get("AZURE_MIGRATION_TOOL_DISABLE_AUTO_UPDATE"):
        return False
    if getattr(sys, "frozen", False):
        return True
    return bool(os.environ.get("AZURE_MIGRATION_TOOL_ENABLE_AUTO_UPDATE"))


def auto_restart_after_download() -> bool:
    return bool(os.environ.get("AZURE_MIGRATION_TOOL_AUTO_RESTART"))


def running_exe_path() -> Optional[Path]:
    if not getattr(sys, "frozen", False):
        return None
    try:
        return Path(sys.executable).resolve()
    except OSError:
        return None


def fetch_latest_release(
    repo: str = DEFAULT_GITHUB_REPO,
    timeout: float = 20.0,
) -> dict:
    """Return the JSON body for GET /releases/latest."""
    url = _GITHUB_API.format(repo=repo)
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": _USER_AGENT,
    }
    response = requests.get(url, headers=headers, timeout=timeout)
    response.raise_for_status()
    return response.json()


def check_for_update(
    current_version: str,
    repo: str = DEFAULT_GITHUB_REPO,
    timeout: float = 20.0,
) -> Optional[UpdateInfo]:
    """
    Compare current_version to the latest GitHub release.

    Returns None if the check fails (network, no releases, etc.).
    """
    try:
        release = fetch_latest_release(repo=repo, timeout=timeout)
    except requests.RequestException:
        return None

    tag = release.get("tag_name") or ""
    latest = normalize_release_version(tag)
    if not latest:
        name = release.get("name") or ""
        latest = normalize_release_version(name)
    if not latest:
        return None

    notes = summarize_release_notes_for_user(release.get("body") or "")

    page_url = release.get("html_url") or f"https://github.com/{repo}/releases/latest"
    portable_url, setup_url = _classify_asset_urls(release.get("assets") or [])

    return UpdateInfo(
        current_version=current_version,
        latest_version=latest,
        release_page_url=page_url,
        portable_download_url=portable_url,
        setup_download_url=setup_url,
        release_notes=notes,
    )


def should_prompt_for_update(info: UpdateInfo) -> bool:
    """True if user has not dismissed this latest version."""
    if not info.is_update_available:
        return False
    dismissed = read_dismissed_update_version()
    return dismissed != info.latest_version


def should_silent_download(info: UpdateInfo) -> bool:
    if not info.is_update_available or not info.can_download_in_app:
        return False
    dismissed = read_dismissed_update_version()
    if dismissed == info.latest_version:
        return False
    ready = get_ready_staged_exe(info.current_version)
    if ready and ready[0] == info.latest_version:
        return False
    return True


def download_release_asset(
    url: str,
    dest: Path,
    timeout: float = 900.0,
    progress_callback: Optional[ProgressCallback] = None,
) -> None:
    """Download a release asset to dest (atomic via .part file)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_suffix(dest.suffix + ".part")
    headers = {"User-Agent": _USER_AGENT}
    with requests.get(url, stream=True, timeout=timeout, headers=headers) as response:
        response.raise_for_status()
        total = int(response.headers.get("content-length") or 0)
        downloaded = 0
        with open(partial, "wb") as handle:
            for chunk in response.iter_content(chunk_size=256 * 1024):
                if not chunk:
                    continue
                handle.write(chunk)
                downloaded += len(chunk)
                if progress_callback:
                    progress_callback(downloaded, total)
    if partial.stat().st_size < 1024 * 1024:
        partial.unlink(missing_ok=True)
        raise ValueError("Downloaded file is too small to be a valid build.")
    partial.replace(dest)


def download_and_stage_update(
    info: UpdateInfo,
    progress_callback: Optional[ProgressCallback] = None,
) -> Path:
    """Download the NSIS setup from the release and record it in the staged manifest."""
    url = info.setup_download_url
    if not url:
        raise ValueError("No NSIS setup (AzureMigrationTool_Setup_*.exe) on this release.")
    dest = staged_setup_path(info.latest_version)
    download_release_asset(url, dest, progress_callback=progress_callback)
    write_staged_update(info.latest_version, dest)
    return dest


def launch_staged_installer(setup_path: Path) -> None:
    """Start the downloaded NSIS setup (closes this app first via installer taskkill)."""
    path = setup_path.resolve()
    if not path.is_file():
        raise FileNotFoundError(str(path))
    if sys.platform.startswith("win"):
        os.startfile(str(path))  # type: ignore[attr-defined]
    else:
        subprocess.Popen([str(path)], close_fds=True)


def resolve_github_repo() -> str:
    """Repo slug owner/name for API calls (override via env for forks)."""
    override = os.environ.get("AZURE_MIGRATION_TOOL_GITHUB_REPO", "").strip()
    if override:
        return override
    try:
        from azure_migration_tool import __github_repo__  # type: ignore[attr-defined]

        if __github_repo__:
            return str(__github_repo__).strip()
    except (ImportError, AttributeError):
        pass
    return DEFAULT_GITHUB_REPO
