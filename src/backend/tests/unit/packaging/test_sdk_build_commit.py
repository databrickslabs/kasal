"""Which Kasal produced a result: the wheel's build commit, else the checkout's
commit, else the installed version. The folder name and the summary both follow
from it, so a version is never printed as a commit."""

import sys
import types

import pytest

import kasal
from kasal.sdk.benchmark import recording
from kasal.sdk.benchmark.report import commit_label, run_folder_name


def _build_info(monkeypatch: pytest.MonkeyPatch, commit: str | None) -> None:
    module = types.ModuleType("kasal._build_info")
    module.GIT_COMMIT = commit  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kasal._build_info", module)


def test_build_commit_is_the_commit_recorded_in_the_wheel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _build_info(monkeypatch, "aa142b0b1")

    assert recording.build_commit() == "aa142b0b1"


def test_build_commit_is_none_when_the_wheel_recorded_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _build_info(monkeypatch, None)

    assert recording.build_commit() is None


def test_build_commit_is_none_in_a_source_checkout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A null entry makes the import fail, as a checkout without the module does.
    monkeypatch.setitem(sys.modules, "kasal._build_info", None)

    assert recording.build_commit() is None


def test_running_commit_prefers_the_built_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _build_info(monkeypatch, "aa142b0b1")
    monkeypatch.setattr(recording, "current_commit", lambda *_: "ffffffff0")

    assert recording.running_commit() == "aa142b0b1"


def test_running_commit_uses_the_checkout_when_nothing_was_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "kasal._build_info", None)
    monkeypatch.setattr(recording, "current_commit", lambda *_: "ffffffff0")

    assert recording.running_commit() == "ffffffff0"


def test_running_commit_falls_back_to_the_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "kasal._build_info", None)
    monkeypatch.setattr(recording, "current_commit", lambda *_: None)
    monkeypatch.setattr(kasal, "__version__", "2.0.0", raising=False)
    # The checkout test above looks at packaging/; make the package look installed.
    monkeypatch.setattr(kasal, "__file__", "/nowhere/site-packages/kasal/__init__.py")

    assert recording.running_commit() == "v2.0.0"


def test_a_version_is_labelled_as_a_version_not_a_commit() -> None:
    assert commit_label("v2.0.0") == "version 2.0.0"
    assert commit_label("aa142b0b1") == "commit aa142b0b1"
    assert commit_label("aa142b0b1-dirty") == "commit aa142b0b1-dirty"
    assert commit_label(None) == "unknown"


def test_the_folder_name_keeps_the_commit_or_the_version() -> None:
    assert run_folder_name("2026-12-15", "aa142b0b1") == "2026-12-15_aa142b0b1"
    assert run_folder_name("2026-12-15", "v2.0.0") == "2026-12-15_v2.0.0"
