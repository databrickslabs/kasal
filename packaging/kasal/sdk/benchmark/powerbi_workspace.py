"""Find or create the Power BI workspace of a benchmark publish, with a service principal.

A workspace is created only when the caller asks for it (``create=True``), its
name starts with ``kasal_benchmark``, and the named capacity is visible to the
principal. A workspace of that name that already exists is used as it is:
nothing about it is changed here. Each step is announced before it is done.
"""

from __future__ import annotations

import re
from typing import Callable, Protocol

from kasal.sdk.benchmark.powerbi_publish import PublishError

__all__ = ["WORKSPACE_PREFIX", "WorkspaceApi", "resolve_workspace"]

#: A workspace this module creates has a name that starts with this.
WORKSPACE_PREFIX = "kasal_benchmark"
_NAME = re.compile(r"kasal_benchmark[A-Za-z0-9_\-]{0,200}")


class WorkspaceApi(Protocol):
    """The calls the workspace step needs; ``PowerBiApi`` provides them."""

    def workspace_id(self, display_name: str) -> str | None: ...

    def capacity_id(self, display_name: str) -> str | None: ...

    def create_workspace(self, display_name: str, capacity_id: str) -> str: ...


def resolve_workspace(
    api: WorkspaceApi,
    *,
    name: str,
    create: bool,
    capacity_name: str | None,
    say: Callable[[str], None] = print,
) -> tuple[str, bool]:
    """The id of the workspace named ``name``, and whether this call created it.

    Args:
        api: The service principal's calls.
        name: The workspace's display name.
        create: Create the workspace when it is not there.
        capacity_name: The capacity display name to assign a created workspace to.
            Required with ``create``.
        say: Where each step is announced, before it is done.

    Raises:
        PublishError: a name outside the prefix when creating, no capacity name, a
            capacity the principal cannot see, or a missing workspace when not
            creating.
    """
    if create and not _NAME.fullmatch(name):
        raise PublishError(
            f"a workspace is created only with a name that starts with "
            f"{WORKSPACE_PREFIX!r} and uses letters, digits, '_' and '-': {name!r}"
        )
    existing = api.workspace_id(name)
    if existing is not None:
        say(
            f"workspace {name!r} exists: it is used as it is, its settings are not changed"
        )
        return existing, False
    if not create:
        raise PublishError(
            f"no workspace named {name!r} is visible to this service principal; "
            "pass --create-workspace with --capacity-name to create it"
        )
    if not capacity_name:
        raise PublishError("--create-workspace needs --capacity-name")
    capacity = api.capacity_id(capacity_name)
    if capacity is None:
        raise PublishError(
            f"no capacity named {capacity_name!r} is visible to this service principal"
        )
    say(f"creating workspace {name!r} on capacity {capacity_name!r}")
    return api.create_workspace(name, capacity), True
