"""A secret too short to be one is refused by name, and never shown."""

import pytest

from kasal.sdk.secrets import ResolutionError

from .test_sdk_secrets import Scope, resolver


# ------------------------------------------- a secret too short to be one


@pytest.mark.parametrize("value", ["xy", "q9w", "z"])
def test_a_secret_shorter_than_four_characters_is_refused_by_name(tmp_path, value):
    subject = resolver(tmp_path, env={"KASAL_SECRET_CLIENT_SECRET": value})

    with pytest.raises(ResolutionError) as raised:
        subject.resolve("${secret:client_secret}")

    message = str(raised.value)
    assert "${secret:client_secret}" in message
    assert "KASAL_SECRET_CLIENT_SECRET" in message
    assert "4 characters" in message
    assert value not in message


def test_a_scope_secret_shorter_than_four_characters_is_refused_and_missing_says_so(
    tmp_path,
):
    scope = Scope({"client-secret": "ab"})
    subject = resolver(tmp_path, scope=scope)

    with pytest.raises(ResolutionError, match="4 characters") as raised:
        subject.resolve("${secret:client_secret}")
    assert "'ab'" not in str(raised.value)
    assert subject.missing("${secret:client_secret}", check_secrets=True) == [
        str(raised.value)
    ]


def test_an_environment_credential_shorter_than_four_characters_is_refused(tmp_path):
    subject = resolver(tmp_path, env={"DB_TOKEN": "ab", "REGION": "us"})

    with pytest.raises(ResolutionError, match="DB_TOKEN"):
        subject.resolve("${env:DB_TOKEN}")
    # A name that does not read as a credential is a plain value, however short.
    assert subject.resolve("${env:REGION}") == "us"
