"""Size limits on what the headless commands read from disk.

A definition file and the content of a ``${file:…}`` or ``${output:…}``
reference are read whole into memory, and the reference's content is sent to
the server as a tool setting. A file far larger than either can be is refused
before it is read.
"""

from pathlib import Path

import pytest

from kasal.sdk import definitions, secrets
from kasal.sdk.definitions import DefinitionError, load_definition
from kasal.sdk.secrets import ResolutionError, Resolver
from kasal.sdk.settings import load_settings

CREW = '{"name": "Crew", "nodes": [{"id": "t", "type": "taskNode", "data": {}}]}'


def _resolver(tmp_path: Path) -> Resolver:
    path = tmp_path / "kasal.yml"
    path.write_text("version: 1\n", encoding="utf-8")
    return Resolver(load_settings(path, env={}), env={})


def test_the_limits_are_five_megabytes():
    assert definitions.MAX_DEFINITION_BYTES == 5 * 1024 * 1024
    assert secrets.MAX_FILE_BYTES == 5 * 1024 * 1024


def test_a_definition_at_the_limit_is_read_and_one_above_it_is_not(
    tmp_path, monkeypatch
):
    path = tmp_path / "crew.json"
    path.write_text(CREW, encoding="utf-8")
    monkeypatch.setattr(definitions, "MAX_DEFINITION_BYTES", len(CREW))
    assert load_definition(path).kind == "crew"

    monkeypatch.setattr(definitions, "MAX_DEFINITION_BYTES", len(CREW) - 1)
    with pytest.raises(DefinitionError, match="is larger than") as caught:
        load_definition(path)
    assert str(path) in str(caught.value)
    assert "not valid JSON" not in str(caught.value)


def test_a_definition_that_is_too_large_is_not_opened(tmp_path, monkeypatch):
    path = tmp_path / "crew.json"
    path.write_text(CREW, encoding="utf-8")
    monkeypatch.setattr(definitions, "MAX_DEFINITION_BYTES", 1)
    monkeypatch.setattr(
        Path, "read_text", lambda *a, **k: pytest.fail("the file was read")
    )
    with pytest.raises(DefinitionError, match="is larger than"):
        load_definition(path)


@pytest.mark.parametrize("reference", ["${file:big.txt}", "${output:config/big.txt}"])
def test_a_referenced_file_above_the_limit_is_refused(tmp_path, monkeypatch, reference):
    resolver = _resolver(tmp_path)
    for folder in (tmp_path, resolver.output_dir / "config"):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "big.txt").write_text("0123456789", encoding="utf-8")

    monkeypatch.setattr(secrets, "MAX_FILE_BYTES", 10)
    assert resolver.resolve(reference) == "0123456789"

    monkeypatch.setattr(secrets, "MAX_FILE_BYTES", 9)
    with pytest.raises(ResolutionError, match="is larger than") as caught:
        resolver.resolve(reference)
    assert reference in str(caught.value) and "0123456789" not in str(caught.value)
