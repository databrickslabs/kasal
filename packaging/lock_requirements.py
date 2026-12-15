"""The runtime requirements of the backend, as the lock resolved them.

``hatch_build.py`` calls this while the wheel is built, so the wheel declares
exactly the versions ``src/backend/uv.lock`` pins for the backend's runtime
dependency closure, instead of whatever a fresh resolver would pick today.

Only ``tomllib`` is used, so the module runs in any Python 3.11 and has no
dependency on hatchling. Dev and test groups are never read: they are not in
the closure of the backend package's ``dependencies``.
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

#: The lock's name for the backend package (``[project].name`` of its pyproject).
BACKEND_PACKAGE = "kasal-backend"


def load_lock(path: Path) -> dict[str, Any]:
    """Parse a ``uv.lock`` file."""
    with path.open("rb") as handle:
        return tomllib.load(handle)


def _join_markers(markers: set[str]) -> str:
    """One PEP 508 marker for several paths that reach a package, or '' for any."""
    if not markers or "" in markers:
        return ""
    if len(markers) == 1:
        return next(iter(markers))
    return " or ".join(f"({marker})" for marker in sorted(markers))


def _conjoin(outer: str, inner: str | None) -> str:
    if not inner:
        return outer
    if not outer:
        return inner
    return f"({outer}) and ({inner})"


def runtime_requirements(lock: dict[str, Any]) -> list[str]:
    """``name==version`` lines for the backend's runtime closure, with markers.

    Every package reached from the backend's own dependencies, following base
    dependencies and the optional dependencies (extras) that are requested, is
    pinned to the version in the lock. A package reached only through a
    conditional edge carries the conjunction of the edge markers along the path
    that reaches it (or of every such path, joined with ``or``).

    Raises:
        ValueError: the lock names the backend package twice, or a package in
            the closure comes from a source other than the registry (a git or
            path dependency cannot be expressed as ``==`` against an index).
    """
    packages = lock.get("package", [])
    by_name: dict[str, list[dict[str, Any]]] = {}
    for package in packages:
        by_name.setdefault(package["name"], []).append(package)
    roots = by_name.get(BACKEND_PACKAGE, [])
    if len(roots) != 1:
        raise ValueError(f"uv.lock must name {BACKEND_PACKAGE!r} exactly once")

    markers: dict[tuple[str, str], set[str]] = {}
    seen: set[tuple[str, str, frozenset[str], str]] = set()
    queue: list[tuple[dict[str, Any], frozenset[str], str]] = [
        (roots[0], frozenset(), "")
    ]
    while queue:
        package, extras, marker = queue.pop()
        key = (package["name"], package["version"])
        state = (key[0], key[1], extras, marker)
        if state in seen:
            continue
        seen.add(state)
        if package["name"] != BACKEND_PACKAGE:
            _check_registry(package)
            markers.setdefault(key, set()).add(marker)
        edges = list(package.get("dependencies", []))
        optional = package.get("optional-dependencies", {})
        for extra in sorted(extras):
            edges.extend(optional.get(extra, []))
        for edge in edges:
            target = _target(by_name, edge)
            requested = frozenset(edge.get("extra", []))
            queue.append((target, requested, _conjoin(marker, edge.get("marker"))))

    pins: list[str] = []
    for (name, version), found in sorted(markers.items()):
        if name == BACKEND_PACKAGE:
            continue
        condition = _join_markers(found)
        pins.append(f"{name}=={version}" + (f"; {condition}" if condition else ""))
    return pins


def _target(
    by_name: dict[str, list[dict[str, Any]]], edge: dict[str, Any]
) -> dict[str, Any]:
    """The lock package an edge points to. Unique names need no version."""
    candidates = by_name.get(edge["name"], [])
    if "version" in edge:
        candidates = [p for p in candidates if p["version"] == edge["version"]]
    if len(candidates) != 1:
        raise ValueError(f"uv.lock has no single package for edge {edge!r}")
    return candidates[0]


def _check_registry(package: dict[str, Any]) -> None:
    source = package.get("source", {})
    if set(source) != {"registry"}:
        raise ValueError(
            f"{package['name']} comes from {sorted(source)}, not a registry; "
            "it cannot be pinned with == in the wheel"
        )


def requirement_versions(requirements: list[str]) -> dict[str, str]:
    """``{name: version}`` of the unconditional or conditional pins, for checks."""
    versions: dict[str, str] = {}
    for line in requirements:
        head = line.split(";", 1)[0].strip()
        name, _, version = head.partition("==")
        versions[name] = version
    return versions
