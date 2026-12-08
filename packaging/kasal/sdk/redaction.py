"""Replacing credentials in what a run writes, and finding them in text.

A credential is a value passed as ``secrets`` (a resolved ``${secret:…}``, an
environment credential, the sign-in token), or a value under a key that names
one (``settings.is_secret_key``). Both are replaced by ``REDACTED`` wherever
they occur in a record: ``scrub`` does that for a value and everything inside
it, ``redact_text`` for ``key: value`` pairs written inside a text.

``artifacts`` writes the records; this module holds the rules it applies, so
that every place a value is shown (errors, progress lines, summaries) uses the
same search.
"""

import base64
import json
import os
import re
from typing import Any, Collection, Mapping
from urllib.parse import quote, quote_plus

from kasal.sdk.settings import MIN_SECRET_LENGTH, is_plain_value, is_secret_key

__all__ = [
    "CREDENTIAL_VARIABLES",
    "MIN_SECRET_LENGTH",
    "REDACTED",
    "Needles",
    "environment_secrets",
    "holds_secret",
    "redact_text",
    "redacted",
    "scrub",
    "scrub_text",
    "scrubbed",
]

REDACTED = "***REDACTED***"

#: Environment variables that hold a Databricks credential when they are set.
CREDENTIAL_VARIABLES = (
    "DATABRICKS_TOKEN",
    "DATABRICKS_CLIENT_SECRET",
    "DATABRICKS_API_KEY",
)

# "key": "value" inside text, also where the quotes are JSON-escaped (\" or
# \\\"). The run of backslashes is bounded: an unbounded one makes a long row of
# backslashes quadratic to search.
_QUOTED_PAIR = re.compile(
    r"""(?P<kq>\\{0,7}["'])(?P<key>[A-Za-z0-9_.\-]{1,80})(?P=kq)(?P<sep>\s*:\s*)"""
    r"""(?P<vq>\\{0,7}["'])(?P<value>.*?)(?<!\\)(?P=vq)""",
    re.DOTALL,
)
# key: and key= without quotes (YAML, query strings, log lines). Only the key
# is matched here, so that `https:` does not take the rest of an address with it.
_BARE_KEY = re.compile(r"(?<![A-Za-z0-9_.\-])(?P<key>[A-Za-z0-9_.\-]{1,80})\s*[:=]\s*")
_BARE_VALUE = re.compile(r"""[^\s"'\\,;&{}\[\]()]+""")
_WHITE_SPACE = re.compile(r"\s+")
# What may stand between two characters of a multi-line secret: white space, or
# the JSON escape of a line break or a tab (a tool that echoes it as JSON text).
_BETWEEN = r"(?:\s|\\[nrt])*"


# --------------------------------------------------------------------------
# credentials
# --------------------------------------------------------------------------


def _forms(secret: str) -> set[str]:
    """The ways one secret can appear in text that was encoded on its way here."""
    raw = secret.encode("utf-8")
    encoded = {
        base64.b64encode(raw).decode("ascii"),
        base64.urlsafe_b64encode(raw).decode("ascii"),
    }
    forms = {
        secret,
        json.dumps(secret)[1:-1],
        json.dumps(secret, ensure_ascii=False)[1:-1],
        # escaped twice: JSON text carried inside a JSON string
        json.dumps(json.dumps(secret)[1:-1])[1:-1],
        quote(secret, safe=""),
        quote_plus(secret),
        *encoded,
        *(form.rstrip("=") for form in encoded),
    }
    return {form for form in forms if len(form) >= MIN_SECRET_LENGTH}


def environment_secrets(env: Mapping[str, str] | None = None) -> set[str]:
    """The Databricks credentials the environment holds, to pass as ``secrets``.

    A run signed in from the environment (``databricks.auth: env``) never
    names its credential in the settings file, so nothing else would know to
    look for it in what the server sends back.

    Args:
        env: The environment to read; this process's when ``None``.
    """
    values = os.environ if env is None else env
    found = {str(values.get(name) or "").strip() for name in CREDENTIAL_VARIABLES}
    return {value for value in found if len(value) >= MIN_SECRET_LENGTH}


class Needles:
    """Every form of the credentials, each as a pattern, longest first.

    A credential that spans lines (a key's PEM body) is matched with any white
    space, or none, between its characters: a tool that echoes it may have
    turned the line breaks into spaces, or dropped them. A single-line
    credential is matched exactly.
    """

    def __init__(self, secrets: Collection[str]) -> None:
        found: dict[str, re.Pattern[str]] = {}
        for secret in secrets:
            if not isinstance(secret, str):
                continue
            value = secret.strip()
            if len(value) < MIN_SECRET_LENGTH:
                continue
            for form in _forms(value):
                found.setdefault(form, re.compile(re.escape(form)))
            if _WHITE_SPACE.search(value):
                compact = _WHITE_SPACE.sub("", value)
                for form in _forms(compact):
                    found[form] = re.compile(_BETWEEN.join(map(re.escape, form)))
        self._items = sorted(found.items(), key=lambda item: len(item[0]), reverse=True)

    def __bool__(self) -> bool:
        return bool(self._items)

    def holds(self, text: str) -> bool:
        """Whether a credential, in any form, occurs in the text."""
        return any(pattern.search(text) for _, pattern in self._items)

    def scrub(self, text: str) -> str:
        """The text with every credential form replaced."""
        for _, pattern in self._items:
            text = pattern.sub(REDACTED, text)
        return text


def scrubbed(value: Any, needles: Needles) -> Any:
    if isinstance(value, str):
        return needles.scrub(value)
    if isinstance(value, Mapping):
        return {
            scrubbed(key, needles): scrubbed(item, needles)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [scrubbed(item, needles) for item in value]
    return value


def scrub(value: Any, secrets: Collection[str]) -> Any:
    """A copy of ``value`` with every occurrence of each secret replaced.

    Works through mappings (keys and values), lists and text. A secret is also
    found in its JSON-escaped, URL-quoted and base64 forms, because a tool's
    answer travels as text inside JSON and may quote a request it made.
    White space around a secret is ignored, and a secret that spans lines is
    found whatever white space stands between its lines. A secret shorter than
    ``MIN_SECRET_LENGTH`` characters is not searched for: it would match
    ordinary words. (A run refuses such a secret before it starts.)

    This finds a secret that was encoded as a whole. It cannot find one that
    was encoded together with other text (base64 of a longer string).
    """
    needles = Needles(secrets)
    return scrubbed(value, needles) if needles else value


def holds_secret(text: str, needles: Needles) -> bool:
    return needles.holds(text)


def scrub_text(text: str, needles: Needles) -> str:
    return needles.scrub(text)


def _is_credential(key: str, value: str) -> bool:
    return (
        bool(value)
        and value != REDACTED
        and is_secret_key(key)
        and not is_plain_value(value)
    )


def redact_text(text: str) -> tuple[str, bool]:
    """Replace the value of every credential-named ``key: value`` pair in text."""
    changed = False

    def quoted(match: re.Match[str]) -> str:
        nonlocal changed
        if not _is_credential(match["key"], match["value"]):
            return match[0]
        changed = True
        key = f"{match['kq']}{match['key']}{match['kq']}"
        return f"{key}{match['sep']}{match['vq']}{REDACTED}{match['vq']}"

    text = _QUOTED_PAIR.sub(quoted, text)
    pieces: list[str] = []
    position = 0
    for found in _BARE_KEY.finditer(text):
        # The key is judged before its value is read: reading the value of
        # every `word:` in a long text is what makes this slow.
        if found.start() < position or not is_secret_key(found["key"]):
            continue
        value = _BARE_VALUE.match(text, found.end())
        if value is None or not _is_credential(found["key"], value[0]):
            continue
        pieces += [text[position : found.end()], REDACTED]
        position = value.end()
        changed = True
    pieces.append(text[position:])
    return "".join(pieces), changed


def redacted(value: Any, where: str, found: list[str]) -> Any:
    """A copy of ``value`` with credential values replaced; ``found`` gets their paths."""
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for key, item in value.items():
            path = f"{where}.{key}" if where else str(key)
            if is_secret_key(str(key)) and isinstance(item, str) and item:
                clean[key] = REDACTED
                found.append(path)
            else:
                clean[key] = redacted(item, path, found)
        return clean
    if isinstance(value, (list, tuple)):
        return [
            redacted(item, f"{where}[{index}]", found)
            for index, item in enumerate(value)
        ]
    if isinstance(value, str):
        text, changed = redact_text(value)
        if changed:
            found.append(f"{where} (inside the text)")
        return text
    return value
