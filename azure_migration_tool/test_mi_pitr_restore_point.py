# -*- coding: utf-8 -*-
"""Unit tests for MI PITR restore-point resolution (no Azure calls)."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from src.azure_mgmt.mi_pitr_restore import (
    UNKNOWN_WINDOW_EXTRA_LAG_SECONDS,
    LATEST_RESTORE_POINT_LAG_SECONDS,
    PITR_STAGING_SUFFIX,
    RestoreWindow,
    _latest_allowed_restore_time,
    pitr_staging_database_name,
    resolve_restore_point_in_time,
)


class TestLatestAllowedRestoreTime(unittest.TestCase):
    def test_known_window_uses_base_lag_only(self) -> None:
        fixed = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
        window = RestoreWindow(earliest=fixed - timedelta(days=1))
        with patch("src.azure_mgmt.mi_pitr_restore.datetime") as mdt:
            mdt.now.return_value = fixed
            mdt.side_effect = lambda *a, **k: datetime(*a, **k)
            latest = _latest_allowed_restore_time(window, requested="latest")
        self.assertEqual(latest, fixed - timedelta(seconds=LATEST_RESTORE_POINT_LAG_SECONDS))

    def test_unknown_window_adds_extra_lag_for_auto(self) -> None:
        fixed = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
        window = RestoreWindow()
        total_lag = LATEST_RESTORE_POINT_LAG_SECONDS + UNKNOWN_WINDOW_EXTRA_LAG_SECONDS
        with patch("src.azure_mgmt.mi_pitr_restore.datetime") as mdt:
            mdt.now.return_value = fixed
            mdt.side_effect = lambda *a, **k: datetime(*a, **k)
            latest = _latest_allowed_restore_time(window, requested="latest")
        self.assertEqual(latest, fixed - timedelta(seconds=total_lag))


class TestResolveRestorePointInTime(unittest.TestCase):
    def test_auto_latest_returns_iso_z(self) -> None:
        arm_id = (
            "/subscriptions/s/resourceGroups/rg/providers/Microsoft.Sql/"
            "managedInstances/mi/databases/db"
        )
        window = RestoreWindow(earliest=datetime(2020, 1, 1, tzinfo=timezone.utc))

        with patch(
            "src.azure_mgmt.mi_pitr_restore.get_managed_database_restore_window",
            return_value=window,
        ):
            rp, err = resolve_restore_point_in_time(
                MagicMock(),
                source_database_arm_id=arm_id,
                requested="latest",
            )
        self.assertIsNone(err)
        self.assertIsNotNone(rp)
        assert rp is not None
        self.assertTrue(rp.endswith("Z"))


class TestStagingName(unittest.TestCase):
    def test_suffix(self) -> None:
        self.assertEqual(pitr_staging_database_name("SLD_FIT"), f"SLD_FIT{PITR_STAGING_SUFFIX}")


if __name__ == "__main__":
    unittest.main()