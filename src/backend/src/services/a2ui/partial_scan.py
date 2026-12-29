"""Forgiving parse of a truncated A2UI surface: read what is complete so far.

The composer's model writes ONE large surface object, and the streamer wants to
ship each component the moment it is whole. ``scan_partial`` reads a buffer that
may stop anywhere — mid-string, mid-number, mid-component — and returns the
surface kind, root, components and dataModel entries that are already complete.

A recursive-descent reader that raises ``_Incomplete`` the moment it runs out of
input. Truncation is the NORMAL case here (we are parsing mid-generation), so it
is a control-flow signal rather than an error: whatever was fully read before it
fires is complete and safe to emit.

Stdlib only, relative imports only: vendored into every exported app alongside
``stream.py`` (see ``portable.PORTABLE_MODULES``).
"""

from __future__ import annotations

import json

from .incremental_surface import PartialSurface


class _Incomplete(Exception):
    """The buffer ends mid-value. Everything read before this point is valid."""


def _loads(raw: str) -> object:
    """``raw`` as JSON, or `_Incomplete` when it does not parse yet."""
    try:
        return json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise _Incomplete from exc


def _string_end(s: str, quote_at: int) -> int:
    """The index just past the string opened at ``quote_at``, or -1 if still open."""
    n = len(s)
    j = quote_at + 1
    while j < n:
        c = s[j]
        if c == "\\":
            j += 2
            continue
        if c == '"':
            return j + 1
        j += 1
    return -1


def _container_end(s: str, start: int) -> int:
    """The index of the bracket closing the container at ``start``, or -1."""
    n = len(s)
    depth = 0
    j = start
    while j < n:
        c = s[j]
        if c == '"':
            j = _string_end(s, j)
            if j == -1:
                return -1
            continue
        if c in "{[":
            depth += 1
        elif c in "}]":
            depth -= 1
            if depth == 0:
                return j
        j += 1
    return -1


class _Reader:
    __slots__ = ("s", "i")

    def __init__(self, s: str, i: int = 0) -> None:
        self.s = s
        self.i = i

    def ws(self) -> str:
        s, n = self.s, len(self.s)
        while self.i < n and s[self.i] in " \t\r\n":
            self.i += 1
        if self.i >= n:
            raise _Incomplete
        return s[self.i]

    def take(self, ch: str) -> None:
        if self.ws() != ch:
            raise _Incomplete
        self.i += 1

    def string(self) -> str:
        """Read a complete JSON string, or raise if it is still open."""
        if self.ws() != '"':
            raise _Incomplete
        end = _string_end(self.s, self.i)
        if end == -1:
            raise _Incomplete
        raw = self.s[self.i : end]
        self.i = end
        result = _loads(raw)
        if not isinstance(result, str):  # a closed quote always parses to one
            raise _Incomplete
        return result

    def value(self) -> object:
        """Read one complete JSON value. Raises `_Incomplete` if truncated."""
        c = self.ws()
        if c == '"':
            return self.string()
        if c == "{" or c == "[":
            return self._container()
        # number / true / false / null — complete only once a delimiter follows,
        # otherwise a buffer ending in "12" might really be "1234".
        s, n = self.s, len(self.s)
        j = self.i
        while j < n and s[j] not in ",}] \t\r\n":
            j += 1
        if j >= n:
            raise _Incomplete
        out = _loads(s[self.i : j])
        self.i = j
        return out

    def _container(self) -> object:
        """Slice a balanced {...} / [...] and hand it to json.loads."""
        end = _container_end(self.s, self.i)
        if end == -1:
            raise _Incomplete
        out = _loads(self.s[self.i : end + 1])
        self.i = end + 1
        return out


def _strip_preamble(text: str) -> str:
    """Drop a ``` fence or any prose before the surface object."""
    s = (text or "").lstrip()
    if s.startswith("```"):
        nl = s.find("\n")
        s = s[nl + 1 :] if nl != -1 else ""
    start = s.find("{")
    return s[start:] if start != -1 else ""


def scan_partial(text: str) -> PartialSurface:
    """Read as much of a (possibly still-generating) surface as is complete.

    Never raises: a buffer that is not yet parseable simply yields an empty
    ``PartialSurface``, and the caller emits nothing this round. Every failure
    the reader can meet surfaces as ``_Incomplete`` (``_loads`` converts a JSON
    or recursion error), so that is the only exception there is to catch.
    """
    out = PartialSurface()
    try:
        body = _strip_preamble(text)
        if not body:
            return out
        r = _Reader(body)
        r.take("{")
        while True:
            c = r.ws()
            if c == "}":
                out.complete = True
                return out
            if c == ",":
                r.i += 1
                continue
            _scan_entry(r, out)
    except _Incomplete:
        return out


def _scan_entry(r: _Reader, out: PartialSurface) -> None:
    """Read one ``"key": value`` of the surface object into ``out``."""
    key = r.string()
    r.take(":")
    if key == "components":
        _scan_array_items(r, out.components)
        return
    if key == "dataModel":
        _scan_object_entries(r, out.data_model)
        return
    value = r.value()
    if not isinstance(value, str):
        return
    if key == "surfaceKind":
        out.surface_kind = value
    elif key == "root":
        out.root = value


def _scan_array_items(r: _Reader, sink: list[dict[str, object]]) -> None:
    """Append every COMPLETE element of an array, then re-raise on truncation."""
    r.take("[")
    while True:
        c = r.ws()
        if c == "]":
            r.i += 1
            return
        if c == ",":
            r.i += 1
            continue
        item = r.value()  # raises _Incomplete on a half-written element
        if isinstance(item, dict):
            sink.append(item)


def _scan_object_entries(r: _Reader, sink: dict[str, object]) -> None:
    """Record every COMPLETE key/value of an object, then re-raise on truncation."""
    r.take("{")
    while True:
        c = r.ws()
        if c == "}":
            r.i += 1
            return
        if c == ",":
            r.i += 1
            continue
        key = r.string()
        r.take(":")
        sink[key] = r.value()  # raises _Incomplete on a half-written value
