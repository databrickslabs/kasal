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
# An unquoted value runs to the end of the line, or to a quote, a bracket, or a
# `,` `;` `&` separator (`k=v;k2=v2`, `a=1&b=2`).
_VALUE_RUN = re.compile(r"""[^\n"'\\,;&{}\[\]()]*""")
# Another `key=` or `key:` after a blank: `k=v k2=v2` ends the first value there.
# The `(?!=)` keeps base64 padding (`... dw==`) from reading as a pair.
_NEXT_PAIR = re.compile(r"\s[A-Za-z0-9_.\-]{1,80}\s*(?:[:]|=(?!=))")
# A word after an auth scheme: the credential is what follows it.
_AUTH_SCHEME = re.compile(
    r"(?i)(?:bearer|basic|token|digest|negotiate|ntlm|apikey)[ \t]+(?=\S)"
)
# A quoted value after a bare key: GITHUB_TOKEN='ghp_...'. Bounded so that a
# line of unclosed quotes cannot make the search quadratic.
_QUOTED_TAIL = re.compile(r"""(?P<q>["'])(?P<body>[^\n]{0,4096}?)(?<!\\)(?P=q)""")
# scheme://user:secret@host, where the secret is what sits before the @.
_URL_PASSWORD = re.compile(
    r"(?P<head>\b[A-Za-z][A-Za-z0-9+.\-]{0,30}://[^\s/:@]{0,200}:)"
    r"(?P<secret>[^\s/@]{1,400})(?=@)"
)
# curl -u user:secret, and --user user:secret.
_CURL_USER = re.compile(
    r"(?P<head>(?<![\w-])(?:-u|--user)(?:\s+|=))(?P<user>[^\s:'\"]{1,200})"
    r":(?P<secret>[^\s'\"]{1,400})"
)
_PERCENT = re.compile(r"%[0-9A-F]{2}")
_WHITE_SPACE = re.compile(r"\s+")
# What may stand between two characters of a multi-line secret: white space, or
# the JSON escape of a line break or a tab (a tool that echoes it as JSON text).
_BETWEEN = r"(?:\s|\\[nrt])*"


# --------------------------------------------------------------------------
# credentials
# --------------------------------------------------------------------------


def _lower_escapes(text: str) -> str:
    """``%2F`` as ``%2f``: a tool may write the hex digits in either case."""
    return _PERCENT.sub(lambda match: match.group(0).lower(), text)


def _base64_cores(raw: bytes) -> set[str]:
    """The base64 characters a secret fixes wherever it sits in a longer text.

    base64 reads three bytes at a time, so a secret inside a longer text (the
    ``user:`` of a Basic credential) is grouped differently for each offset. The
    groups wholly inside the secret encode the same characters at every offset;
    the first and last characters also depend on the neighbouring bytes, so they
    are left out.
    """
    cores: set[str] = set()
    for lead in range(3):
        padded = b"\x00" * lead + raw
        first = -(-lead // 3)  # the first group that starts inside the secret
        last = (lead + len(raw)) // 3  # groups ending inside it: [first, last)
        for encode in (base64.b64encode, base64.urlsafe_b64encode):
            cores.add(encode(padded).decode("ascii")[4 * first : 4 * last])
    return cores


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
        _lower_escapes(quote(secret, safe="")),
        quote_plus(secret),
        _lower_escapes(quote_plus(secret)),
        *encoded,
        *(form.rstrip("=") for form in encoded),
        *_base64_cores(raw),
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

    Base64 of a longer text is found too: the characters a secret fixes in
    base64 (every whole group of it, at each of the three alignments) are
    searched for. The first and last characters of a secret inside base64 depend
    on the text around it, so they are not, and may stay visible.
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


def _credential_span(text: str, start: int, end: int) -> tuple[int, int]:
    """Where the credential in ``text[start:end]`` begins: after an auth scheme word."""
    scheme = _AUTH_SCHEME.match(text, start, end)
    return (scheme.end(), end) if scheme else (start, end)


def _unquoted_end(text: str, start: int) -> int:
    """Where an unquoted value starting at ``start`` ends.

    It ends at the end of the line or a separator, and before another `key=`
    or `key:` pair that follows a blank (``k=v k2=v2``). Trailing blanks are not
    part of it.
    """
    end = _VALUE_RUN.match(text, start).end()  # type: ignore[union-attr]
    pair = _NEXT_PAIR.search(text, start, end)
    if pair is not None:
        end = pair.start()
    return start + len(text[start:end].rstrip(" \t"))


def _bare_value_span(text: str, start: int) -> tuple[int, int]:
    """The span of the value after a bare key, whether quoted or not."""
    if start < len(text) and text[start] in "\"'":
        quoted = _QUOTED_TAIL.match(text, start)
        if quoted is not None:
            return quoted.span("body")
        # An opening quote with no closing one on the line: the rest is the value.
        start += 1
    return start, _unquoted_end(text, start)


def _url_and_flag_secrets(text: str) -> tuple[str, bool]:
    """The passwords of ``scheme://user:secret@host`` and of ``curl -u user:secret``."""
    changed = False

    def url(match: re.Match[str]) -> str:
        nonlocal changed
        changed = True
        return f"{match['head']}{REDACTED}"

    def flag(match: re.Match[str]) -> str:
        nonlocal changed
        changed = True
        return f"{match['head']}{match['user']}:{REDACTED}"

    text = _URL_PASSWORD.sub(url, text)
    return _CURL_USER.sub(flag, text), changed


def redact_text(text: str) -> tuple[str, bool]:
    """Replace the credential in every credential-named ``key: value`` pair in text.

    The value of such a key runs to the end of the line (or to a separator, see
    ``_unquoted_end``), so a value with blanks in it is redacted whole. After an
    auth scheme word (Bearer, Basic, Token, Digest, ...) the scheme is kept and
    the credential after it is redacted. ``user:secret@host`` in a URL and
    ``curl -u user:secret`` are handled as well.
    """
    text, changed = _url_and_flag_secrets(text)

    def quoted(match: re.Match[str]) -> str:
        nonlocal changed
        value = match["value"]
        scheme = _AUTH_SCHEME.match(value)
        lead = value[: scheme.end()] if scheme else ""
        if not _is_credential(match["key"], value[len(lead) :]):
            return match[0]
        changed = True
        key = f"{match['kq']}{match['key']}{match['kq']}"
        return f"{key}{match['sep']}{match['vq']}{lead}{REDACTED}{match['vq']}"

    text = _QUOTED_PAIR.sub(quoted, text)
    pieces: list[str] = []
    position = 0
    for found in _BARE_KEY.finditer(text):
        # The key is judged before its value is read: reading the value of
        # every `word:` in a long text is what makes this slow.
        if found.start() < position or not is_secret_key(found["key"]):
            continue
        start, end = _bare_value_span(text, found.end())
        start, end = _credential_span(text, start, end)
        if end <= start or not _is_credential(found["key"], text[start:end]):
            continue
        pieces += [text[position:start], REDACTED]
        position = end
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
