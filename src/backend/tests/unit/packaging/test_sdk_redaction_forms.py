"""A known secret in the forms it takes once a tool has encoded or embedded it.

``scrub`` replaces a secret wherever its plain text, JSON-escaped, percent-encoded
or base64-encoded form occurs, including base64 of a longer text (``user:secret``
as a Basic credential), and inside a longer token (``user:secret@host``).
"""

import base64
import json
import re
from pathlib import Path
from urllib.parse import quote

import pytest

from kasal.sdk.artifacts import write_run_outputs
from kasal.sdk.redaction import REDACTED, redact_text, scrub

SECRET = "hunter2pw"


def b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


@pytest.mark.parametrize("lead", ["", "u", "us", "user", "user:", "tenant-user:"])
def test_base64_of_a_longer_text_with_the_secret_inside_is_scrubbed(lead: str) -> None:
    encoded = b64(f"{lead}{SECRET}")

    out = scrub(f"Authorization: Basic {encoded}", [SECRET])

    assert SECRET not in out
    assert encoded not in out


def test_basic_credential_of_user_and_secret_is_scrubbed_completely() -> None:
    header = f"Authorization: Basic {b64('app:' + SECRET)}"

    out = scrub(header, [SECRET])

    assert "Authorization: Basic" in out
    assert b64("app:" + SECRET) not in out
    assert SECRET not in out


def test_urlsafe_base64_of_the_secret_is_scrubbed() -> None:
    secret = "sec?ret>>/+val"  # its standard base64 has + and /
    urlsafe = base64.urlsafe_b64encode(secret.encode()).decode()

    out = scrub(f"token={urlsafe}", [secret])

    assert urlsafe not in out
    assert secret not in out


def test_percent_encoding_in_lower_case_is_scrubbed() -> None:
    secret = "p@ss/word!x"
    lower = re.sub(
        r"%[0-9A-F]{2}", lambda m: m.group(0).lower(), quote(secret, safe="")
    )
    assert lower != quote(secret, safe="")

    out = scrub(f"https://h.example.com/?pw={lower}", [secret])

    assert lower not in out
    assert "word" not in out


def test_percent_encoding_in_upper_case_is_scrubbed() -> None:
    secret = "p@ss/word!x"
    out = scrub(f"https://h.example.com/?pw={quote(secret, safe='')}", [secret])
    assert "ss%2F" not in out
    assert "word" not in out


def test_json_escaped_secret_is_scrubbed_inside_a_tool_answer() -> None:
    secret = 'pa"ss\\word-value'
    answer = json.dumps({"error": f"request carried {json.dumps(secret)[1:-1]}"})

    out = scrub(answer, [secret])

    assert "word-value" not in out
    assert REDACTED in out


def test_secret_embedded_in_a_longer_token_is_scrubbed() -> None:
    # A made-up address, put together here so that no literal connection string
    # with a password sits in the file.
    out = scrub("postgresql://app:" + SECRET + "@db.internal:5432/app", [SECRET])

    assert out == f"postgresql://app:{REDACTED}@db.internal:5432/app"


def test_a_basic_credential_of_a_key_name_is_redacted_when_the_secret_is_unknown() -> (
    None
):
    text, changed = redact_text(f"Authorization: Basic {b64('app:' + SECRET)}")

    assert changed
    assert "Authorization: Basic" in text
    assert b64("app:" + SECRET) not in text
    assert SECRET not in text


def test_tool_error_echoing_the_secret_in_base64_is_clean_in_result_json(
    tmp_path: Path,
) -> None:
    echoed = f"401 for Authorization: Basic {b64('app:' + SECRET)} (retry later)"
    traces = [{"event_type": "tool_error", "output": echoed}]

    written = write_run_outputs(
        tmp_path / "out",
        execution={"status": "FAILED", "result": {"error": echoed}},
        history=[],
        traces=traces,
        secrets=[SECRET],
    )

    for name in ("result.json", "traces.jsonl"):
        content = (tmp_path / "out" / name).read_text(encoding="utf-8")
        assert SECRET not in content
        assert b64("app:" + SECRET) not in content
    assert written.files
