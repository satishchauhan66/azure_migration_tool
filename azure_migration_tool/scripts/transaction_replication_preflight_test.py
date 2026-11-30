#!/usr/bin/env python
"""CLI: run transactional replication pre-flight (WAVE 9 QA defaults)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from azure_migration_tool.src.replication.transactional_replication import (  # noqa: E402
    TransactionReplicationConfig,
    run_transaction_replication_preflight,
)

QA_DEFAULTS = {
    "row_label": "WAVE 9 QA",
    "src_server": r"db-surveydesign-test",
    "src_db": "SurveyFormExport_PreProd",
    "src_auth": "windows",
    "dest_server": "route66-qa-eus2-sqlmi-02.28065f71d854.database.windows.net",
    "dest_db": "SurveyFormExport_PreProd",
    "dest_auth": "entra_mfa",
    "dest_user": "satish.chauhan@pressganey.com",
    "snapshot_unc_path": r"\\gpitd-shir01.us.pressganey.com\sqlbackups",
    "skip_unc_probe": True,
    "dest_managed_instance": True,
}


def main() -> int:
    p = argparse.ArgumentParser(description="Transaction replication pre-flight")
    p.add_argument("--src-server", default=QA_DEFAULTS["src_server"])
    p.add_argument("--src-db", default=QA_DEFAULTS["src_db"])
    p.add_argument("--src-auth", default=QA_DEFAULTS["src_auth"])
    p.add_argument("--src-user", default="")
    p.add_argument("--dest-server", default=QA_DEFAULTS["dest_server"])
    p.add_argument("--dest-db", default=QA_DEFAULTS["dest_db"])
    p.add_argument("--dest-auth", default=QA_DEFAULTS["dest_auth"])
    p.add_argument("--dest-user", default=QA_DEFAULTS["dest_user"])
    p.add_argument("--snapshot-unc", default=QA_DEFAULTS["snapshot_unc_path"])
    p.add_argument("--tables", default="", help="Comma-separated schema.table list for PK check")
    p.add_argument("--label", default=QA_DEFAULTS["row_label"])
    args = p.parse_args()

    row = dict(QA_DEFAULTS)
    row.update(
        {
            "row_label": args.label,
            "src_server": args.src_server,
            "src_db": args.src_db,
            "src_auth": args.src_auth,
            "src_user": args.src_user,
            "dest_server": args.dest_server,
            "dest_db": args.dest_db,
            "dest_auth": args.dest_auth,
            "dest_user": args.dest_user,
            "snapshot_unc_path": args.snapshot_unc,
            "replication_tables": [t.strip() for t in args.tables.split(",") if t.strip()],
        }
    )
    cfg = TransactionReplicationConfig.from_row(row)

    def log(msg: str) -> None:
        print(msg, flush=True)

    result = run_transaction_replication_preflight(cfg, log)
    print()
    for line in result.summary_lines():
        print(line)
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())