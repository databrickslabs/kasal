"""What `kasal run` announces: nothing is announced as started before its checks pass."""

from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from kasal.sdk import session, transport
from kasal.sdk.settings import Settings, load_settings


def settings_at(tmp_path: Path, *, auth: str = "profile", url: str = "") -> Settings:
    lines = ["version: 1", "databricks:", f"  auth: {auth}", "  profile: migration"]
    if url:
        lines += ["server:", f"  url: {url}"]
    path = tmp_path / "kasal.yml"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return load_settings(path, env={})


async def opened(settings: Settings, lines: list[str]) -> None:
    async with session.open_client(settings, lines.append, True, ()):
        pass


async def test_a_profile_that_cannot_load_is_announced_nowhere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(profile: str) -> dict[str, str]:
        raise transport.TransportError(
            f"Databricks profile {profile!r} could not be loaded"
        )

    monkeypatch.setattr(transport, "databricks_env", refuse)
    lines: list[str] = []

    with pytest.raises(transport.TransportError, match="could not be loaded"):
        await opened(settings_at(tmp_path), lines)

    assert lines == []


async def test_a_data_folder_that_cannot_be_used_is_announced_nowhere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @asynccontextmanager
    async def refuse(*args, **kwargs):
        raise transport.TransportError("the data folder is not Kasal's")
        yield  # pragma: no cover - makes this an asynccontextmanager

    monkeypatch.setattr(transport, "local_app", refuse)
    lines: list[str] = []

    with pytest.raises(transport.TransportError):
        await opened(settings_at(tmp_path, auth="env"), lines)

    assert lines == []


async def test_a_server_that_refuses_the_address_is_announced_nowhere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @asynccontextmanager
    async def refuse(*args, **kwargs):
        raise transport.TransportError("the server address must use https")
        yield  # pragma: no cover

    monkeypatch.setattr(transport, "remote_app", refuse)
    lines: list[str] = []

    with pytest.raises(transport.TransportError):
        await opened(settings_at(tmp_path, url="http://kasal.example.com"), lines)

    assert lines == []


async def test_an_in_process_run_announces_its_start_once_it_has_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @asynccontextmanager
    async def opens(*args, **kwargs):
        yield object()

    monkeypatch.setattr(transport, "local_app", opens)
    lines: list[str] = []

    settings = settings_at(tmp_path, auth="env")
    await opened(settings, lines)

    data = settings.server.data_dir
    assert lines == [f"starting Kasal in-process (data in {data})"]
