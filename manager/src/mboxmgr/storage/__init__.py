"""Persistent MagicBox Manager state."""

from mboxmgr.storage.models import StoredRuntime
from mboxmgr.storage.repository import RuntimeRepository
from mboxmgr.storage.sqlite import (
    LATEST_SCHEMA_VERSION,
    DatabaseVersionError,
    SqliteRuntimeRepository,
)

__all__ = [
    "LATEST_SCHEMA_VERSION",
    "DatabaseVersionError",
    "RuntimeRepository",
    "SqliteRuntimeRepository",
    "StoredRuntime",
]
