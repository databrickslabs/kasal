"""A data directory that is a symbolic link is refused, and its target is left alone.

``kasal init`` and the output writer refuse a symbolic link where a folder is
written; the data directory follows the same rule. Nothing about the target is
read or changed: its mode and its contents stay as they are.
"""

import os
from pathlib import Path

import pytest

from kasal.sdk import transport
from kasal.sdk.transport import TransportError

pytestmark = pytest.mark.skipif(
    os.name == "nt", reason="POSIX symbolic links and modes"
)


def _mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


def test_a_symlink_to_an_empty_folder_is_refused_and_its_mode_kept(
    tmp_path: Path,
) -> None:
    target = tmp_path / "not_kasal"
    target.mkdir()
    target.chmod(0o755)
    link = tmp_path / "data_link"
    link.symlink_to(target, target_is_directory=True)

    with pytest.raises(TransportError, match="symbolic link"):
        transport._data_directory(link)

    assert _mode(target) == 0o755


def test_a_symlink_to_a_kasal_folder_is_refused_too(tmp_path: Path) -> None:
    target = tmp_path / "kasal"
    target.mkdir()
    (target / transport.LOCK_FILE).write_text("")
    target.chmod(0o755)
    link = tmp_path / "data_link"
    link.symlink_to(target, target_is_directory=True)

    with pytest.raises(TransportError, match="symbolic link"):
        transport._data_directory(link)

    assert _mode(target) == 0o755


def test_a_dangling_symlink_is_refused(tmp_path: Path) -> None:
    link = tmp_path / "data_link"
    link.symlink_to(tmp_path / "missing", target_is_directory=True)

    with pytest.raises(TransportError, match="symbolic link"):
        transport._data_directory(link)

    assert not (tmp_path / "missing").exists()


async def test_local_app_refuses_a_symlinked_data_dir_before_it_touches_the_target(
    tmp_path: Path,
) -> None:
    target = tmp_path / "not_kasal"
    target.mkdir()
    target.chmod(0o755)
    link = tmp_path / "data_link"
    link.symlink_to(target, target_is_directory=True)

    with pytest.raises(TransportError, match="symbolic link"):
        async with transport.local_app(link):
            pass

    assert _mode(target) == 0o755
    assert list(target.iterdir()) == []


def test_a_real_folder_below_a_symlinked_parent_is_still_accepted(
    tmp_path: Path,
) -> None:
    """Only the data directory itself is judged; a link above it (``/tmp`` on macOS) is normal."""
    real_parent = tmp_path / "real"
    real_parent.mkdir()
    link_parent = tmp_path / "linked"
    link_parent.symlink_to(real_parent, target_is_directory=True)

    transport._data_directory(link_parent / "data")

    assert _mode(real_parent / "data") == 0o700
