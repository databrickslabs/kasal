"""Where a run's outputs go before they replace the last good ones.

A run writes into ``<folder>/.staging/`` while it runs, and is judged when it
ends. ``<folder>`` is ``<output_dir>/<run>/``, or ``<output_dir>/<run>/<model>/``
for a model of a model list.

- It **succeeded** (completed, no tool error, every file written): the folder's
  outputs are removed (``remove_previous_outputs``) and the staged files are
  moved in (``publish``). A ``.failed/`` left by an earlier failure is removed.
- It **did not succeed**: the folder keeps the last good outputs as they were.
  The staged files, the failed run's ``result.json``, ``traces.jsonl`` and any
  partial files, are moved to ``<folder>/.failed/`` (``keep_failed``), where they
  can be read. ``.failed/`` holds the latest failed run only.

Names of runs and models cannot start with a dot (``settings.RUN_NAME``), so
neither ``.staging`` nor ``.failed`` can be taken for a run or a model.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Iterable

from kasal.sdk.artifacts import OutputError, _output_folder, remove_previous_outputs
from kasal.sdk.run_folders import FAILED_FOLDER, STAGING_FOLDER

__all__ = [
    "FAILED_FOLDER",
    "STAGING_FOLDER",
    "keep_failed",
    "prepare_staging",
    "publish",
    "rebased",
]

_PRIVATE_DIR = 0o700


def _no_link(path: Path) -> None:
    if path.is_symlink():
        raise OutputError(f"refusing to write through a symbolic link: {path}")


def prepare_staging(folder: Path, root: Path) -> Path:
    """Make the empty staging folder of a run, after removing one an earlier,
    interrupted command left. Returns it, absolute."""
    checked = _output_folder(folder, root)
    staging = checked / STAGING_FOLDER
    _no_link(staging)
    try:
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir(parents=True, exist_ok=True, mode=_PRIVATE_DIR)
    except OSError as error:
        raise OutputError(
            f"the staging folder {staging} could not be made "
            f"({type(error).__name__})"
        ) from None
    return staging


def rebased(files: Iterable[Path], staging: Path, target: Path) -> tuple[Path, ...]:
    """The same files, as they are once the staging folder's content is in ``target``."""
    return tuple(target / path.relative_to(staging) for path in files)


def _move_into(source: Path, target: Path) -> None:
    for entry in sorted(source.iterdir()):
        destination = target / entry.name
        _no_link(destination)
        if entry.is_dir():
            destination.mkdir(exist_ok=True, mode=_PRIVATE_DIR)
            _move_into(entry, destination)
        else:
            os.replace(entry, destination)


def _clear_failed(folder: Path) -> None:
    failed = folder / FAILED_FOLDER
    _no_link(failed)
    if failed.exists():
        shutil.rmtree(failed)


def publish(staging: Path, folder: Path, root: Path) -> None:
    """Make the staged files the outputs of ``folder``, in place of the last run's.

    The earlier outputs are removed first (``remove_previous_outputs``), then the
    staged files are moved in; the staging folder and an earlier ``.failed/`` are
    removed. Raises ``OutputError`` when something on the way is a symbolic link
    or cannot be moved; what was removed or moved before the failure stays so.
    """
    remove_previous_outputs(folder, root=root)
    try:
        _move_into(staging, folder)
        shutil.rmtree(staging)
        _clear_failed(folder)
    except OSError as error:
        raise OutputError(
            f"the outputs could not be moved into {folder} ({type(error).__name__})"
        ) from None


def keep_failed(staging: Path | None, folder: Path) -> Path:
    """Leave the folder's last good outputs alone and put the staged files of a
    run that did not succeed into ``<folder>/.failed/``, replacing an earlier
    failed run's. Without staged files the earlier ``.failed/`` is removed all the
    same: it must not describe a run that is not the last one. Returns the
    ``.failed`` folder."""
    failed = folder / FAILED_FOLDER
    _no_link(failed)
    try:
        if failed.exists():
            shutil.rmtree(failed)
        if staging is not None and staging.is_dir():
            if any(staging.iterdir()):
                staging.rename(failed)
            else:
                shutil.rmtree(staging)
    except OSError as error:
        raise OutputError(
            f"the failed run's output could not be kept in {failed} "
            f"({type(error).__name__})"
        ) from None
    return failed
