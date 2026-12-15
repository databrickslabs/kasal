"""A variable with no value inside longer text is refused, never written as "None".

A single reference keeps a null (its type is kept); inside longer text the null
would reach the tool as the word "None", a silent wrong target.
"""

from pathlib import Path

import pytest

from kasal.sdk.secrets import ResolutionError, Resolver
from kasal.sdk.settings import load_settings


def test_a_null_variable_inside_longer_text_is_refused_not_written_as_none(tmp_path: Path):
    path = tmp_path / "kasal.yml"
    path.write_text(
        "version: 1\nvariables:\n  catalog:\n  schema: sales\nruns: {}\n",
        encoding="utf-8",
    )
    subject = Resolver(load_settings(path, env={}), env={})
    with pytest.raises(ResolutionError) as raised:
        subject.resolve("${var:catalog}.${var:schema}")
    assert "catalog" in str(raised.value)
    assert "None" not in str(raised.value)


def test_a_null_variable_alone_still_keeps_its_null(tmp_path: Path):
    path = tmp_path / "kasal.yml"
    path.write_text("version: 1\nvariables:\n  catalog:\nruns: {}\n", encoding="utf-8")
    subject = Resolver(load_settings(path, env={}), env={})
    assert subject.resolve("${var:catalog}") is None
