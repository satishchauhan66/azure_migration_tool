"""Unit tests for Entra MySQL login name resolution (no live server)."""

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


if __name__ == "__main__":
    test_windows_sam()
    test_group_name_preserved()
    print("ok")