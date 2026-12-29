"""The bytes behind whatever the SDK's ``files.download`` returned.

The SDK may hand back raw bytes, a DownloadResponse (``.contents``), a file-like
or streaming object, or an iterable of chunks, depending on its version and the
transport. :func:`to_bytes` tries one strategy per shape.
"""

import contextlib
import enum
from collections.abc import Callable, Iterable
from typing import Optional, Union


class _Skip(enum.Enum):
    """A ``to_bytes`` strategy's answer for "not my shape, try the next one"."""

    NEXT = enum.auto()


_BytesOutcome = Union[bytes, None, _Skip]


def to_bytes(obj: object) -> Optional[bytes]:
    """The bytes behind whatever ``files.download`` returned, or None.

    The SDK may hand back raw bytes, a DownloadResponse (``.contents``), a
    file-like or streaming object, or an iterable of chunks. The first strategy
    that recognises the shape answers, even when its answer is None.
    """
    if obj is None:
        return None
    if isinstance(obj, (bytes, bytearray)):
        return bytes(obj)
    for strategy in _BYTES_STRATEGIES:
        outcome = strategy(obj)
        if outcome is not _Skip.NEXT:
            return outcome
    return None


def _from_contents(obj: object) -> _BytesOutcome:
    """The common DownloadResponse: the payload is behind ``.contents``."""
    if not hasattr(obj, "contents"):
        return _Skip.NEXT
    return to_bytes(obj.contents)


def _from_read(obj: object) -> _BytesOutcome:
    """A file-like object; a read that fails leaves the next strategy to try."""
    if hasattr(obj, "read"):
        with contextlib.suppress(Exception):
            return to_bytes(obj.read())
    return _Skip.NEXT


def _from_iter_bytes(obj: object) -> _BytesOutcome:
    """A streaming response."""
    if hasattr(obj, "iter_bytes"):
        with contextlib.suppress(Exception):
            return b"".join(obj.iter_bytes())
    return _Skip.NEXT


def _chunk_bytes(chunk: object) -> Optional[bytes]:
    if isinstance(chunk, (bytes, bytearray)):
        return bytes(chunk)
    if hasattr(chunk, "read"):
        return to_bytes(chunk) or None
    return None


def _from_chunks(obj: object) -> _BytesOutcome:
    """A generic iterable of chunks; one that yields no bytes is not a match."""
    if not isinstance(obj, Iterable):
        return _Skip.NEXT
    try:
        chunks = [chunk for chunk in map(_chunk_bytes, obj) if chunk is not None]
    except TypeError:
        return _Skip.NEXT
    return b"".join(chunks) if chunks else _Skip.NEXT


def _from_data(obj: object) -> _BytesOutcome:
    """The last resort: a ``.data`` attribute holding bytes."""
    possible = getattr(obj, "data", None)
    return bytes(possible) if isinstance(possible, (bytes, bytearray)) else None


_BYTES_STRATEGIES: tuple[Callable[[object], _BytesOutcome], ...] = (
    _from_contents,
    _from_read,
    _from_iter_bytes,
    _from_chunks,
    _from_data,
)
