"""SQL identifiers written into statement text: the one validator and the one quoter.

A table, column, schema, database or constraint name cannot be a bound
parameter, so a statement that names one is built as text. Every such name goes
through this module first:

- ``validate_identifier`` for a name the statement uses BARE (unquoted). It
  accepts only ``[A-Za-z_][A-Za-z0-9_]*`` and raises ``ValueError`` otherwise.
  It is a full match: the earlier per-module copies used ``re.match`` against a
  ``^...$`` pattern, which also accepted a trailing newline (``"agents\\n"``).
- ``quote_identifier`` for a name that may hold any character (one read back
  from the database catalogue): it double-quotes the name and doubles any ``"``
  inside it, which is how SQLite and PostgreSQL escape an identifier. Quoting
  also makes a PostgreSQL name case-sensitive, so a caller that relied on the
  unquoted lower-case folding should validate instead.

Values (anything that is data, not a name) are never built into text: pass
them as parameters.
"""

import re

#: Anchored so a plain ``.match`` on it is still a whole-name check; this module
#: uses ``fullmatch``, which is what rejects a trailing newline.
SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str, kind: str = "identifier") -> str:
    """``name`` unchanged when it is a plain SQL identifier, else ``ValueError``.

    Args:
        name: The identifier to check.
        kind: What it names, for the error message (``"table name"``).
    """
    if not isinstance(name, str) or not SAFE_IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"Invalid SQL {kind}: {name!r}")
    return name


def quote_identifier(name: str) -> str:
    """``name`` as a double-quoted SQLite / PostgreSQL identifier (``"`` doubled)."""
    if not isinstance(name, str) or not name or "\x00" in name:
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return '"' + name.replace('"', '""') + '"'
