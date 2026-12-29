"""Regressions in DatabricksVolumeRepository, each run through the real executor.

* A listing never carried a timestamp: the SDK's ``DirectoryEntry`` names it
  ``last_modified``, the repository read ``modification_time``.
* Losing a create race failed the backup: when another run created the volume
  between our read and our create, "already exists" came back as a failure and
  ``upload_file_to_volume`` gave up.
* A catalog or schema named in mixed case got the generic "Failed to create
  volume" error, because only the error text was lower-cased before matching.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from databricks.sdk.errors import NotFound, ResourceAlreadyExists
from databricks.sdk.service.files import DirectoryEntry

from src.repositories.databricks_volume.download_bytes import to_bytes
from src.repositories.databricks_volume_repository import DatabricksVolumeRepository


def _repo_with(client: MagicMock) -> tuple[DatabricksVolumeRepository, object]:
    repo = DatabricksVolumeRepository(user_token=None)
    auth = patch.object(
        repo,
        "_get_client_with_group_context",
        AsyncMock(return_value=(client, None)),
    )
    return repo, auth


@pytest.mark.asyncio
async def test_listing_carries_the_sdk_last_modified_as_modification_time() -> None:
    client = MagicMock()
    client.files.list_directory_contents.return_value = iter(
        [
            DirectoryEntry(
                path="/Volumes/c/s/v/kasal_backup.db",
                name="kasal_backup.db",
                is_directory=False,
                file_size=10,
                last_modified=1700000000000,
            )
        ]
    )
    repo, auth = _repo_with(client)
    with auth:
        result = await repo.list_volume_contents("c", "s", "v")

    assert result == {
        "success": True,
        "path": "/Volumes/c/s/v",
        "files": [
            {
                "path": "/Volumes/c/s/v/kasal_backup.db",
                "name": "kasal_backup.db",
                "is_directory": False,
                "file_size": 10,
                "modification_time": 1700000000000,
            }
        ],
    }


def _lost_create_race() -> MagicMock:
    client = MagicMock()
    client.volumes.read.side_effect = NotFound("Volume 'c.s.v' does not exist.")
    client.volumes.create.side_effect = ResourceAlreadyExists(
        "Volume 'c.s.v' already exists"
    )
    return client


@pytest.mark.asyncio
async def test_create_volume_that_lost_the_race_reads_as_existing() -> None:
    repo, auth = _repo_with(_lost_create_race())
    with auth:
        result = await repo.create_volume_if_not_exists("c", "s", "v")

    assert result == {
        "success": True,
        "exists": True,
        "message": "Volume already exists",
    }


@pytest.mark.asyncio
async def test_upload_goes_ahead_when_the_volume_appeared_meanwhile() -> None:
    client = _lost_create_race()
    repo, auth = _repo_with(client)
    with auth:
        result = await repo.upload_file_to_volume("c", "s", "v", "f.db", b"data")

    assert result == {"success": True, "path": "/Volumes/c/s/v/f.db", "size": 4}
    client.files.upload.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "Catalog 'Main' does not exist.",
            "Catalog 'Main' does not exist. Please create it first in Databricks.",
        ),
        (
            "Schema `Main`.`Sales` does not exist.",
            "Schema 'Main.Sales' does not exist. Please create it first in Databricks.",
        ),
    ],
)
async def test_missing_parent_is_reported_whatever_its_case(
    message: str, expected: str
) -> None:
    client = MagicMock()
    client.volumes.read.side_effect = NotFound("no such volume")
    client.volumes.create.side_effect = NotFound(message)
    repo, auth = _repo_with(client)
    with auth:
        result = await repo.create_volume_if_not_exists("Main", "Sales", "v")

    assert result == {"success": False, "error": expected}


class _FailingRead:
    """A file-like whose read fails, so the streaming strategy must answer."""

    def read(self) -> bytes:
        raise OSError("stream closed")

    def iter_bytes(self) -> list[bytes]:
        return [b"a", b"b"]


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (b"raw", b"raw"),
        (bytearray(b"arr"), b"arr"),
        (SimpleNamespace(contents=SimpleNamespace(read=lambda: b"inner")), b"inner"),
        (SimpleNamespace(contents=None), None),
        (SimpleNamespace(read=lambda: b"file"), b"file"),
        (_FailingRead(), b"ab"),
        ([b"x", SimpleNamespace(read=lambda: b"y"), "ignored"], b"xy"),
        ([b"", b""], b""),
        (SimpleNamespace(data=b"payload"), b"payload"),
        (SimpleNamespace(data="not bytes"), None),
        (None, None),
    ],
)
def test_download_response_shapes_normalise_to_bytes(
    response: object, expected: object
) -> None:
    assert to_bytes(response) == expected
