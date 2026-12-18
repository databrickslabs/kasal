"""The wheel's runtime requirements are the versions uv.lock resolved.

``hatch_build.py`` writes these as ``Requires-Dist`` when the wheel is built; the
function under test is the one it calls. The package_pip smoke test checks the
built wheel's metadata against the same lock.
"""

from pathlib import Path

import lock_requirements
import pytest

BACKEND_LOCK = Path(__file__).resolve().parents[3] / "uv.lock"

# Packages the repo's tests exercise directly, with the versions the lock pins.
KEY_PACKAGES = (
    "pandas",
    "sqlalchemy",
    "fastapi",
    "pydantic",
    "databricks-sdk",
    "litellm",
)


@pytest.fixture(scope="module")
def lock() -> dict:
    return lock_requirements.load_lock(BACKEND_LOCK)


@pytest.fixture(scope="module")
def pins(lock: dict) -> dict[str, str]:
    return lock_requirements.requirement_versions(
        lock_requirements.runtime_requirements(lock)
    )


def _locked_version(lock: dict, name: str) -> str:
    versions = {p["version"] for p in lock["package"] if p["name"] == name}
    assert len(versions) == 1, name
    return versions.pop()


@pytest.mark.parametrize("name", KEY_PACKAGES)
def test_key_packages_are_pinned_to_the_locked_version(
    lock: dict, pins: dict[str, str], name: str
) -> None:
    assert pins[name] == _locked_version(lock, name)


def test_every_pin_is_exact_and_names_a_locked_package(lock: dict) -> None:
    requirements = lock_requirements.runtime_requirements(lock)
    locked = {(p["name"], p["version"]) for p in lock["package"]}

    assert requirements
    for line in requirements:
        head = line.split(";", 1)[0].strip()
        name, sep, version = head.partition("==")
        assert sep == "==", line
        assert (name, version) in locked, line


def test_the_backend_itself_is_not_a_requirement(pins: dict[str, str]) -> None:
    assert "kasal-backend" not in pins


def test_dev_and_test_tools_are_not_runtime_requirements(pins: dict[str, str]) -> None:
    for name in ("pytest", "mypy", "ruff", "black", "pandas-stubs"):
        assert name not in pins


def test_a_conditional_dependency_keeps_its_marker(lock: dict) -> None:
    lines = lock_requirements.runtime_requirements(lock)

    colorama = [line for line in lines if line.startswith("colorama==")]
    assert len(colorama) == 1
    assert "sys_platform == 'win32'" in colorama[0]


def test_an_extra_contributes_its_dependencies(pins: dict[str, str]) -> None:
    # The backend asks for uvicorn[standard]; uvloop is only in that extra.
    assert "uvloop" in pins


def test_a_package_reached_on_several_paths_joins_the_markers() -> None:
    lock = {
        "package": [
            _package(
                "kasal-backend",
                "2.0.0",
                virtual=True,
                deps=[
                    {"name": "a"},
                    {"name": "b"},
                ],
            ),
            _package(
                "a", "1.0", deps=[{"name": "shared", "marker": "os_name == 'nt'"}]
            ),
            _package(
                "b", "1.0", deps=[{"name": "shared", "marker": "os_name == 'posix'"}]
            ),
            _package("shared", "3.0"),
        ]
    }

    lines = lock_requirements.runtime_requirements(lock)

    assert lines == [
        "a==1.0",
        "b==1.0",
        "shared==3.0; (os_name == 'nt') or (os_name == 'posix')",
    ]


def test_an_unconditional_path_drops_the_marker() -> None:
    lock = {
        "package": [
            _package(
                "kasal-backend",
                "2.0.0",
                virtual=True,
                deps=[
                    {"name": "a"},
                    {"name": "shared"},
                ],
            ),
            _package(
                "a", "1.0", deps=[{"name": "shared", "marker": "os_name == 'nt'"}]
            ),
            _package("shared", "3.0"),
        ]
    }

    assert "shared==3.0" in lock_requirements.runtime_requirements(lock)


def test_a_git_dependency_in_the_closure_is_refused() -> None:
    lock = {
        "package": [
            _package("kasal-backend", "2.0.0", virtual=True, deps=[{"name": "fork"}]),
            _package("fork", "0.1", source={"git": "https://example.com/fork.git"}),
        ]
    }

    with pytest.raises(ValueError, match="not a registry"):
        lock_requirements.runtime_requirements(lock)


def test_a_lock_without_the_backend_package_is_refused() -> None:
    with pytest.raises(ValueError, match="kasal-backend"):
        lock_requirements.runtime_requirements({"package": []})


def _package(
    name: str,
    version: str,
    *,
    virtual: bool = False,
    deps: list | None = None,
    source: dict | None = None,
) -> dict:
    if source is None:
        source = (
            {"virtual": "."} if virtual else {"registry": "https://pypi.org/simple"}
        )
    return {
        "name": name,
        "version": version,
        "source": source,
        "dependencies": deps or [],
    }
