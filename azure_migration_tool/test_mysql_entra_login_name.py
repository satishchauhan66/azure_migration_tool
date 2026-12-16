"""Unit tests for Entra MySQL login name resolution (no live server)."""

from gui.utils.azure_mysql_entra_discovery import mysql_login_for_entra_identity
from gui.utils.mysql_connection import (
    _looks_like_windows_sam_name,
    resolve_mysql_entra_login_name,
)


def test_windows_sam():
    assert _looks_like_windows_sam_name("chauhs")
    assert _looks_like_windows_sam_name(r"CORP\alice")
    assert not _looks_like_windows_sam_name("AZC_IT-66degrees-Sandbox-Contributors")
    assert not _looks_like_windows_sam_name("user@corp.com")


def test_group_name_preserved():
    group = "AZC_IT-66degrees-Sandbox-Contributors"
    assert resolve_mysql_entra_login_name(group) == group


def test_email_maps_to_group_admin():
    group = "AZC_IT-66degrees-Sandbox-Contributors"
    email = "alice@corp.com"
    assert mysql_login_for_entra_identity(email, [group]) == group


def test_email_kept_when_user_is_entra_admin():
    email = "alice@corp.com"
    assert mysql_login_for_entra_identity(email, [email]) == email


if __name__ == "__main__":
    test_windows_sam()
    test_group_name_preserved()
    test_email_maps_to_group_admin()
    test_email_kept_when_user_is_entra_admin()
    print("ok")