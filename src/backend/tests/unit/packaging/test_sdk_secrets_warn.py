"""A credential of 4 to 7 characters is used, but ``validate`` and ``run`` warn about it.

The warning names the key or the variable the credential came from, never the
value, and says that outputs may be over-redacted. Under 4 characters the run
is refused (see ``test_sdk_secrets_short``); 8 and more are not warned about.
"""

import asyncio
from pathlib import Path

from kasal.sdk import runner
from kasal.sdk.secrets import WARN_SECRET_LENGTH, Resolver
from kasal.sdk.settings import load_settings

from .test_sdk_runner import TWO_CREWS, FakeClient, write_project
from .test_sdk_secrets import Scope, resolver

SHORT = "abcde"  # 5 characters


def test_the_warning_width_is_eight_characters() -> None:
    assert WARN_SECRET_LENGTH == 8


def test_a_resolved_short_secret_is_labelled_by_its_key_and_not_its_value(
    tmp_path: Path,
) -> None:
    subject = resolver(tmp_path, env={"KASAL_SECRET_CLIENT_SECRET": SHORT})

    assert subject.resolve("${secret:client_secret}") == SHORT

    labels = subject.short_secrets()
    assert labels == [
        "${secret:client_secret} (environment variable KASAL_SECRET_CLIENT_SECRET)"
    ]
    assert SHORT not in " ".join(labels)


def test_a_scope_secret_of_eight_characters_is_not_warned_about(tmp_path: Path) -> None:
    subject = resolver(tmp_path, scope=Scope({"client-secret": "abcdefgh"}))

    subject.resolve("${secret:client_secret}")

    assert subject.short_secrets() == []


def test_run_warns_by_key_and_keeps_the_value_out_of_every_line(tmp_path: Path) -> None:
    settings = load_settings(
        write_project(tmp_path, TWO_RUNS_CONFIG, **TWO_CREWS), env={}
    )
    resolver_ = Resolver(settings, env={"KASAL_SECRET_CLIENT_SECRET": SHORT})
    events: list[str] = []

    asyncio.run(
        runner.run(
            settings,
            ["config"],
            client=FakeClient(),  # type: ignore[arg-type]
            on_event=events.append,
            resolver=resolver_,
        )
    )

    warnings = [line for line in events if line.startswith("warning: config:")]
    assert any(
        "${secret:client_secret}" in line and "8 characters" in line
        for line in warnings
    )
    assert all(SHORT not in line for line in events)


def test_validate_warns_about_a_typed_in_credential_by_its_place(
    tmp_path: Path,
) -> None:
    settings = load_settings(
        write_project(tmp_path, TYPED_IN_CONFIG, **TWO_CREWS), env={}
    )

    problems = runner.validate(settings, ["config"])

    warnings = [p for p in problems if not p.blocking and "8 characters" in p.message]
    assert warnings, [str(p) for p in problems]
    assert any(
        "client_secret" in p.message and "typed in" in p.message for p in warnings
    )
    assert all(SHORT not in str(p) for p in problems)


TWO_RUNS_CONFIG = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    "      Pipeline Config Generator:\n"
    "        client_secret: ${secret:client_secret}\n"
)

TYPED_IN_CONFIG = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    "      Pipeline Config Generator:\n"
    f"        client_secret: {SHORT}\n"
)
