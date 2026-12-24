"""Decode a Lakebase memory row into a :class:`MemoryRecord`.

The shared column list is ``_RECORD_COLUMNS`` in ``lakebase.py``; the unpack
below is positional, so the two must agree.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime

from src.services.memory.engine import MemoryRecord
from src.services.memory.storage.pg_codec import (
    loads_or_empty,
    parse_datetime,
    to_naive_utc,
)


def _naive_or_none(value: object) -> datetime | None:
    """A timestamptz column as naive UTC; NULL (or anything else) as None."""
    return to_naive_utc(value) if isinstance(value, datetime) else None


def record_from_row(row: Sequence[object] | None) -> MemoryRecord | None:
    if row is None:
        return None
    (
        id_val,
        content,
        metadata_val,
        created_at,
        updated_at,
        agent,
        kind,
        valid_from,
        valid_to,
        superseded_by,
        *_,
    ) = (
        list(row) + [None] * 10
    )
    metadata = (
        metadata_val if isinstance(metadata_val, dict) else loads_or_empty(metadata_val)
    )
    scope = metadata.pop("scope", "/") or "/"
    categories = metadata.pop("categories", []) or []
    importance = float(metadata.pop("importance", 0.5) or 0.5)
    source = metadata.pop("source", agent) or None
    private = bool(metadata.pop("private", False))
    last_accessed_raw = metadata.pop("last_accessed", None)
    last_accessed = (
        parse_datetime(last_accessed_raw)
        if last_accessed_raw
        else (
            _naive_or_none(updated_at)
            or _naive_or_none(created_at)
            or datetime.utcnow()
        )
    )
    # CrewAI's recency scoring does ``datetime.utcnow() - record.created_at``
    # (offset-naive). Postgres ``timestamptz`` columns come back offset-aware,
    # so normalise to naive UTC to avoid "can't subtract offset-naive and
    # offset-aware datetimes" in RecallFlow.search_chunks.
    return MemoryRecord(
        id=str(id_val) if id_val is not None else str(uuid.uuid4()),
        content=str(content or ""),
        scope=scope,
        categories=list(categories),
        importance=importance,
        source=source,
        private=private,
        metadata=metadata,
        created_at=_naive_or_none(created_at) or datetime.utcnow(),
        last_accessed=to_naive_utc(last_accessed),
        # ``kind`` validates unknown/NULL to episodic — which is the right
        # reading of any row written before the column existed.
        kind=kind if isinstance(kind, str) else None,
        valid_from=_naive_or_none(valid_from),
        valid_to=_naive_or_none(valid_to),
        superseded_by=superseded_by if isinstance(superseded_by, str) else None,
    )
