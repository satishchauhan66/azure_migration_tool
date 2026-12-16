"""Tests for GitHub release version parsing."""

from src.utils.app_update import (
    UpdateInfo,
    _classify_asset_urls,
    normalize_release_version,
    should_prompt_for_update,
    version_tuple,
)


def test_version_tuple_ordering() -> None:
    assert version_tuple("1.0.0") < version_tuple("1.0.1")
    assert version_tuple("1.6.0") < version_tuple("1.5.99")
    assert version_tuple("build/2.0.10") > version_tuple("1.9.9")
    assert version_tuple("v2.1.0 (main)") == version_tuple("2.1.0")


def test_normalize_release_version() -> None:
    assert normalize_release_version("build/1.2.456") == "1.2.456"
    assert normalize_release_version("v1.0.0") == "1.0.0"


def test_classify_release_assets() -> None:
    assets = [
        {"name": "AzureMigrationTool-1.5.43.exe", "browser_download_url": "https://ex/p.exe"},
        {"name": "AzureMigrationTool_Setup_1.5.43.exe", "browser_download_url": "https://ex/s.exe"},
    ]
    portable, setup = _classify_asset_urls(assets)
    assert portable == "https://ex/p.exe"
    assert setup == "https://ex/s.exe"


def test_in_app_update_requires_nsis_setup() -> None:
    with_setup = UpdateInfo(
        current_version="1.0.0",
        latest_version="2.0.0",
        release_page_url="https://example.com",
        portable_download_url="https://ex/p.exe",
        setup_download_url="https://ex/s.exe",
        release_notes="",
    )
    portable_only = UpdateInfo(
        current_version="1.0.0",
        latest_version="2.0.0",
        release_page_url="https://example.com",
        portable_download_url="https://ex/p.exe",
        setup_download_url=None,
        release_notes="",
    )
    assert with_setup.can_download_in_app is True
    assert with_setup.download_url == "https://ex/s.exe"
    assert portable_only.can_download_in_app is False


def test_should_prompt_respects_dismissed(tmp_path, monkeypatch) -> None:
    dismissed = tmp_path / "dismissed_update_version.txt"
    monkeypatch.setattr(
        "src.utils.app_update.dismissed_update_version_path",
        lambda: str(dismissed),
    )
    info = UpdateInfo(
        current_version="1.0.0",
        latest_version="2.0.0",
        release_page_url="https://example.com",
        portable_download_url=None,
        setup_download_url=None,
        release_notes="",
    )
    assert should_prompt_for_update(info) is True
    dismissed.write_text("2.0.0", encoding="utf-8")
    assert should_prompt_for_update(info) is False
