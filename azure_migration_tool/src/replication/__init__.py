# Author: Satish Chauhan
"""Transactional replication (on-prem SQL Server → Azure SQL MI) automation."""

from __future__ import annotations

from .transactional_replication import (
    TransactionReplicationConfig,
    TransactionReplicationPreflightResult,
    run_transaction_replication_preflight,
)

__all__ = [
    "TransactionReplicationConfig",
    "TransactionReplicationPreflightResult",
    "run_transaction_replication_preflight",
]