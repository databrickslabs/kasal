"""``redact_text``: the value of a credential-named key, in lines a person or a tool writes.

Each case is a realistic line (a header, a curl command, an env dump, a Python
repr, a traceback, a connection string) with the credential it carries, and
the text around it that must stay. The credential must be gone; the text
around it must not. No backend, no network.
"""

import time

import pytest

from kasal.sdk.redaction import REDACTED, redact_text

# (line, credentials that must not survive, text that must survive)
CASES: list[tuple[str, list[str], list[str]]] = [
    (
        "password: correct horse battery staple",
        ["correct", "horse", "battery", "staple"],
        ["password:"],
    ),
    (
        "Authorization: Bearer dapi0123456789abcdef",
        ["dapi0123456789abcdef"],
        ["Authorization: Bearer"],
    ),
    (
        "Authorization: Basic dXNlcjpodW50ZXIy",
        ["dXNlcjpodW50ZXIy"],
        ["Authorization: Basic"],
    ),
    (
        "Authorization: token ghp_abcdefghijklmnop",
        ["ghp_abcdefghijklmnop"],
        ["Authorization: token"],
    ),
    (
        "Proxy-Authorization: Basic dXNlcjpwYXNz",
        ["dXNlcjpwYXNz"],
        ["Proxy-Authorization: Basic"],
    ),
    ("X-Api-Key: 9f8e7d6c5b4a3210", ["9f8e7d6c5b4a3210"], ["X-Api-Key:"]),
    (
        'curl -H "Authorization: Bearer dapi0123456789" https://api.example.com/v1/items',
        ["dapi0123456789"],
        ["curl -H", "https://api.example.com/v1/items"],
    ),
    (
        "curl -u alice:hunter2pass https://host.example.com/x",
        ["hunter2pass"],
        ["curl -u alice:", "https://host.example.com/x"],
    ),
    (
        "curl --user alice:hunter2pass https://host.example.com/x",
        ["hunter2pass"],
        ["--user alice:"],
    ),
    (
        "export DATABRICKS_TOKEN=dapi0123456789abcdef",
        ["dapi0123456789abcdef"],
        ["export DATABRICKS_TOKEN="],
    ),
    (
        "PGPASSWORD=hunter2xyz\npsql -h db.internal",
        ["hunter2xyz"],
        ["psql -h db.internal"],
    ),
    (
        "HOME=/root\nDATABRICKS_TOKEN=dapi0123abcd\nSHELL=/bin/zsh",
        ["dapi0123abcd"],
        ["HOME=/root", "SHELL=/bin/zsh"],
    ),
    ("{'password': 'hunter2pw', 'user': 'bob'}", ["hunter2pw"], ["'user': 'bob'"]),
    ('{"client_secret": "abc-def-ghi", "name": "x"}', ["abc-def-ghi"], ['"name": "x"']),
    ("[{'name': 'x', 'token': 'tok-9Z8Y7X'}]", ["tok-9Z8Y7X"], ["'name': 'x'"]),
    ("password=hunter2 user=bob", ["hunter2"], ["user=bob"]),
    (
        "https://api.example.com/v1/items?token=abc123def&page=2",
        ["abc123def"],
        ["page=2", "https://api.example.com/v1/items"],
    ),
    (
        "https://api.example.com/v1?access_token=zz99yy88&limit=5",
        ["zz99yy88"],
        ["limit=5"],
    ),
    (
        # Made up, and put together here so that no literal connection string
        # with a password sits in the file.
        "postgresql://app:" + "hunter2pw" + "@db.internal:5432/app",
        ["hunter2pw"],
        ["postgresql://app:", "@db.internal:5432/app"],
    ),
    (
        "jdbc:postgresql://db.internal:5432/app?user=bob&password=hunter2pw",
        ["hunter2pw"],
        ["user=bob"],
    ),
    (
        "jdbc:sqlserver://srv:1433;databaseName=x;user=bob;password=hunter2pw;encrypt=true",
        ["hunter2pw"],
        ["databaseName=x", "encrypt=true"],
    ),
    (
        "Driver={ODBC Driver 18 for SQL Server};Server=srv;UID=bob;PWD=hunter2pw;",
        ["hunter2pw"],
        ["Server=srv", "UID=bob"],
    ),
    (
        "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=QUtDT1VOVEtFWQ==;EndpointSuffix=core.windows.net",
        ["QUtDT1VOVEtFWQ=="],
        ["AccountName=acct", "EndpointSuffix=core.windows.net"],
    ),
    ("Server=srv;Database=db;Password=hunter2pw;", ["hunter2pw"], ["Database=db"]),
    (
        "requests.exceptions.HTTPError: 401 Client Error: Unauthorized for url: https://h.example.com/api?token=abc123tok&x=1",
        ["abc123tok"],
        ["401 Client Error", "x=1"],
    ),
    (
        '  File "/app/run.py", line 12, in main\n    client.get(url="https://h.example.com/?api_key=k3y0000")',
        ["k3y0000"],
        ['File "/app/run.py"', "line 12"],
    ),
    ("client_secret: abc-def\nname: Config crew", ["abc-def"], ["name: Config crew"]),
    ("password: hunter2pw, retries: 3", ["hunter2pw"], ["retries: 3"]),
    ("GITHUB_TOKEN='ghp_abcd1234' make deploy", ["ghp_abcd1234"], ["make deploy"]),
    ("Authorization: Bearer abc.def.ghi (expired)", ["abc.def.ghi"], ["(expired)"]),
    (
        "password: correct horse battery staple\nnext line: fine",
        ["correct", "horse", "battery", "staple"],
        ["next line: fine"],
    ),
    ("api_key = sk-live-123456 # rotate", ["sk-live-123456"], ["api_key ="]),
    (
        "Authorization: Bearer dapi0123456789abcdef\nContent-Type: application/json",
        ["dapi0123456789abcdef"],
        ["Content-Type: application/json"],
    ),
    ("ValueError: bad password: hunter2pw", ["hunter2pw"], ["ValueError: bad"]),
    ("Authorization: Digest realm=x, token=dg3st0k", ["dg3st0k"], ["realm=x"]),
]


@pytest.mark.parametrize(
    ("line", "gone", "kept"), CASES, ids=[c[0][:40] for c in CASES]
)
def test_a_credential_in_a_realistic_line_is_redacted_and_its_context_kept(
    line: str, gone: list[str], kept: list[str]
) -> None:
    text, changed = redact_text(line)

    assert changed
    assert REDACTED in text
    for secret in gone:
        assert secret not in text, f"{secret!r} survived in {text!r}"
    for benign in kept:
        assert benign in text, f"{benign!r} was lost from {text!r}"


@pytest.mark.parametrize(
    "line",
    [
        "Using table abcd and version 0.9",
        "Set-Cookie: session=abc123",
        "Authorization:",
        "retries: 3, timeout=30, token_count: 12",
        "tokens: 5 passes: 2",
    ],
)
def test_text_without_a_credential_is_left_as_it_is(line: str) -> None:
    assert redact_text(line) == (line, False)


def test_a_number_or_boolean_under_a_credential_key_is_not_redacted() -> None:
    assert redact_text("password_length: 8") == ("password_length: 8", False)
    assert redact_text("api_key=true") == ("api_key=true", False)


ADVERSARIAL = {
    "space run after a key": "password:" + " " * 50_000 + "x",
    "many keys with long unquoted values": "password: " + "a " * 25_000,
    "repeated bare keys": "password=" * 10_000,
    "scheme separators without a host": "://" * 16_000,
    "userinfo-like run without a closing at": "https://" + "a:" * 25_000,
    "quoted pairs with no closing quote": '"k": "' * 8_000,
    "single-quoted repr pairs": "'password': '" * 4_000,
    "a run of backslashes after a key": "password: " + "\\" * 50_000,
    "a long word with no separator": "password" + "a" * 50_000,
    "curl user flag without a colon": "-u " + "a" * 50_000,
    "repeated curl user flags": "--user " * 8_000,
    "long bearer token": "Authorization: Bearer " + "x" * 50_000,
}


@pytest.mark.parametrize("name", sorted(ADVERSARIAL))
def test_redaction_of_an_adversarial_50k_input_is_linear_in_time(name: str) -> None:
    text = ADVERSARIAL[name]
    assert len(text) >= 45_000

    started = time.perf_counter()
    redact_text(text)
    elapsed = time.perf_counter() - started

    # Linear work takes milliseconds here; quadratic work takes minutes.
    assert elapsed < 2.0, f"{name}: {elapsed:.2f}s for {len(text)} characters"
