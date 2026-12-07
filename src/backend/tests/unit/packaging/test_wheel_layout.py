"""The wheel ships what `pip install kasal` promises, and nothing leaks.

The documentation (src/docs/PIP_PACKAGE.md) states the layout: one top-level
package, the backend and built UI under ``kasal/_app``, the example crews and
flows under ``kasal/_examples``, and a ``kasal`` command. These tests read the
root ``pyproject.toml`` instead of building a wheel, so they run in the normal
suite in milliseconds. The built wheel itself is checked by the smoke test in
``src/package_pip.py``, whose pure parts are tested here too.
"""

import importlib.util
import os
import subprocess
import sys
import tomllib
import zipfile
from fnmatch import fnmatch
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[5]
PACKAGE = ROOT / "packaging" / "kasal"
SDK = PACKAGE / "sdk"

WHEEL_FORCE_INCLUDE = {
    "src/backend/src": "kasal/_app/src",
    "src/frontend_static": "kasal/_app/frontend_static",
    "src/docs/examples": "kasal/_examples",
}

# Modules the headless package must not load just by being imported. The
# backend (`src`) is the hard rule; the rest are its heavy dependencies, which
# would add seconds to `kasal init` and `kasal validate`.
BACKEND_ONLY_MODULES = ("src", "fastapi", "sqlalchemy", "litellm", "databricks.sdk")


@pytest.fixture(scope="module")
def pyproject() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


@pytest.fixture(scope="module")
def package_pip() -> ModuleType:
    """`src/package_pip.py`, loaded by path: it is a script, not a package."""
    spec = importlib.util.spec_from_file_location(
        "kasal_package_pip", ROOT / "src" / "package_pip.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _ignored_by_git(paths: list[Path]) -> list[str]:
    """Paths git ignores. hatchling drops ignored files from a build silently."""
    if not paths:
        return []
    result = subprocess.run(
        ["git", "check-ignore", *[str(p.relative_to(ROOT)) for p in paths]],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    # 0 = some are ignored, 1 = none are; anything else is git failing.
    assert result.returncode in (0, 1), result.stderr
    return result.stdout.split()


class TestWheel:
    def test_one_top_level_package(self, pyproject: dict) -> None:
        wheel = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]
        assert wheel["packages"] == ["packaging/kasal"]
        assert (PACKAGE / "__init__.py").is_file()

    def test_force_includes_land_under_the_kasal_package(self, pyproject: dict) -> None:
        wheel = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]
        assert wheel["force-include"] == WHEEL_FORCE_INCLUDE
        # A target outside kasal/ would add a second name to site-packages.
        assert all(t.startswith("kasal/_") for t in wheel["force-include"].values())

    def test_tracked_force_include_sources_exist(self) -> None:
        # src/frontend_static is a build artifact (gitignored) and is checked
        # by package_pip.py at build time instead.
        assert (ROOT / "src" / "backend" / "src" / "main.py").is_file()
        examples = ROOT / "src" / "docs" / "examples"
        assert list(examples.glob("crew_*.json")), "no example crews to ship"
        assert list(examples.glob("flow_*.json")), "no example flows to ship"

    def test_examples_are_not_gitignored(self) -> None:
        examples = [p for p in (ROOT / "src" / "docs" / "examples").iterdir()]
        assert _ignored_by_git(examples) == []

    def test_console_script(self, pyproject: dict) -> None:
        assert pyproject["project"]["scripts"] == {"kasal": "kasal.cli:main"}
        assert (PACKAGE / "cli.py").is_file()
        assert (PACKAGE / "__main__.py").is_file()

    def test_dependencies_come_from_the_backend(self, pyproject: dict) -> None:
        assert pyproject["project"]["dynamic"] == ["dependencies"]
        assert "dependencies" not in pyproject["project"]
        hook = pyproject["tool"]["hatch"]["metadata"]["hooks"]["custom"]["path"]
        assert (ROOT / hook).is_file()

    def test_python_version_matches_the_backend(self, pyproject: dict) -> None:
        backend = tomllib.loads(
            (ROOT / "src" / "backend" / "pyproject.toml").read_text()
        )
        assert (
            pyproject["project"]["requires-python"]
            == backend["project"]["requires-python"]
        )


class TestSdist:
    """`uv build` makes the wheel FROM the sdist, so the sdist needs every input."""

    def test_carries_every_wheel_input(self, pyproject: dict) -> None:
        targets = pyproject["tool"]["hatch"]["build"]["targets"]
        sdist = targets["sdist"]
        forced = set(sdist.get("force-include", {}))
        needed = [
            "pyproject.toml",
            "README.md",
            pyproject["tool"]["hatch"]["metadata"]["hooks"]["custom"]["path"],
            # hatch_build.py reads the dependency list from here.
            "src/backend/pyproject.toml",
            "packaging/kasal/cli.py",
            "packaging/kasal/sdk/__init__.py",
            *[f"{source}/x" for source in targets["wheel"]["force-include"]],
        ]
        missing = [
            path
            for path in needed
            if not any(fnmatch(path, pattern) for pattern in sdist["include"])
            and not any(path.startswith(f"{source}/") for source in forced)
        ]
        assert missing == []

    def test_gitignored_inputs_are_forced_in(self, pyproject: dict) -> None:
        # A plain include of a gitignored directory is dropped without a word.
        sdist = pyproject["tool"]["hatch"]["build"]["targets"]["sdist"]
        assert sdist["force-include"] == {"src/frontend_static": "src/frontend_static"}


class TestSdkPackage:
    def test_every_directory_with_code_is_a_package(self) -> None:
        missing = sorted(
            str(directory.relative_to(ROOT))
            for directory in {p.parent for p in PACKAGE.rglob("*.py")}
            if not (directory / "__init__.py").is_file()
        )
        assert missing == []

    def test_data_files_are_not_gitignored(self) -> None:
        data_files = [
            path
            for path in SDK.rglob("*")
            if path.is_file()
            and path.suffix not in (".py", ".pyc")
            and "__pycache__" not in path.parts
        ]
        assert _ignored_by_git(data_files) == []

    def test_imports_without_the_backend(self, tmp_path: Path) -> None:
        """Importing every `kasal.sdk` module loads neither `src` nor its stack.

        Run in a subprocess whose only extra path is `packaging/`, from an
        empty directory, as it is for an installed wheel: `src` is not
        importable there, so a module-level `from src...` fails outright.
        """
        modules = sorted(
            ".".join(path.relative_to(PACKAGE.parent).with_suffix("").parts)
            for path in SDK.rglob("*.py")
            if path.name != "__init__.py"
        )
        code = (
            "import importlib, importlib.util, sys\n"
            "assert importlib.util.find_spec('src') is None, 'src is importable'\n"
            f"for name in ['kasal.sdk', *{modules!r}]:\n"
            "    importlib.import_module(name)\n"
            f"for prefix in {BACKEND_ONLY_MODULES!r}:\n"
            "    loaded = [m for m in sys.modules if m == prefix or m.startswith(prefix + '.')]\n"
            "    assert not loaded, f'importing kasal.sdk loaded {loaded[:3]}'\n"
        )
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env["PYTHONPATH"] = str(PACKAGE.parent)
        result = subprocess.run(
            [sys.executable, "-c", code],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr


def _wheel(path: Path, names: list[str], metadata: str = "") -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        for name in names:
            archive.writestr(name, "")
        archive.writestr("kasal-0.0.0.dist-info/METADATA", metadata)
    return path


class TestSmokeTestHelpers:
    """The parts of the wheel smoke test that need no build."""

    def _complete(self, package_pip: ModuleType) -> list[str]:
        return [
            *package_pip.REQUIRED_IN_WHEEL,
            *[f"{prefix}file" for prefix in package_pip.REQUIRED_PREFIXES],
        ]

    def test_required_files_match_the_declared_layout(
        self, package_pip: ModuleType
    ) -> None:
        targets = set(WHEEL_FORCE_INCLUDE.values())
        for name in (*package_pip.REQUIRED_IN_WHEEL, *package_pip.REQUIRED_PREFIXES):
            forced = any(name.startswith(f"{target}/") for target in targets)
            in_package = (PACKAGE.parent / name).exists()
            assert forced or in_package, f"{name} is not produced by the build"

    def test_accepts_a_complete_wheel(
        self, package_pip: ModuleType, tmp_path: Path
    ) -> None:
        wheel = _wheel(tmp_path / "ok.whl", self._complete(package_pip))
        package_pip.check_wheel_layout(wheel)

    @pytest.mark.parametrize(
        "dropped", ["kasal/_app/src/main.py", "kasal/_examples/file", "kasal/cli.py"]
    )
    def test_rejects_a_wheel_missing_a_file(
        self, package_pip: ModuleType, tmp_path: Path, dropped: str
    ) -> None:
        names = [name for name in self._complete(package_pip) if name != dropped]
        with pytest.raises(SystemExit, match="missing"):
            package_pip.check_wheel_layout(_wheel(tmp_path / "bad.whl", names))

    def test_rejects_a_second_top_level_name(
        self, package_pip: ModuleType, tmp_path: Path
    ) -> None:
        names = [*self._complete(package_pip), "src/main.py"]
        with pytest.raises(SystemExit, match="unexpected top-level names \\['src'\\]"):
            package_pip.check_wheel_layout(_wheel(tmp_path / "leak.whl", names))

    def test_headless_requirements_use_the_declared_versions(
        self, package_pip: ModuleType, tmp_path: Path
    ) -> None:
        metadata = (
            "Requires-Dist: httpx>=0.26.0\n"
            "Requires-Dist: PyYAML>=6.0 ; python_version < '4'\n"
            "Requires-Dist: fastapi>=0.110\n"
        )
        wheel = _wheel(tmp_path / "deps.whl", [], metadata)
        assert package_pip.headless_requirements(wheel) == [
            "PyYAML>=6.0",
            "httpx>=0.26.0",
        ]

    def test_undeclared_headless_requirement_stops_the_build(
        self,
        package_pip: ModuleType,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A package the SDK imports but the wheel does not declare is an error.

        Otherwise the smoke test passes on a wheel whose `kasal init` only
        works while another dependency happens to pull the package in.
        """
        monkeypatch.setattr(package_pip, "KNOWN_UNDECLARED", frozenset())
        wheel = _wheel(tmp_path / "deps.whl", [], "Requires-Dist: httpx>=0.26.0\n")
        with pytest.raises(SystemExit, match="does not declare pyyaml"):
            package_pip.headless_requirements(wheel)

    def test_the_known_undeclared_package_is_installed_by_name_with_a_warning(
        self,
        package_pip: ModuleType,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        wheel = _wheel(tmp_path / "deps.whl", [], "Requires-Dist: httpx>=0.26.0\n")

        assert package_pip.headless_requirements(wheel) == ["pyyaml", "httpx>=0.26.0"]
        assert "does not declare pyyaml" in capsys.readouterr().out

    def test_the_known_gap_is_only_pyyaml(self, package_pip: ModuleType) -> None:
        """The exception must not grow: a new undeclared package is a defect."""
        assert package_pip.KNOWN_UNDECLARED == frozenset({"pyyaml"})

    @pytest.mark.parametrize(
        ("requirement", "name"),
        [
            ("PyYAML>=6.0", "pyyaml"),
            ("databricks_sdk", "databricks-sdk"),
            ("ruamel.yaml==0.18", "ruamel-yaml"),
            ("httpx[http2]>=0.26", "httpx"),
        ],
    )
    def test_requirement_names_compare_as_pip_compares_them(
        self, package_pip: ModuleType, requirement: str, name: str
    ) -> None:
        assert package_pip._distribution_name(requirement) == name

    def test_the_import_check_covers_every_sdk_module(
        self, package_pip: ModuleType
    ) -> None:
        """The smoke import walks the package, so a new module is not skipped."""
        assert "pkgutil.walk_packages(kasal.sdk.__path__" in package_pip.SMOKE_IMPORT
        compile(package_pip.SMOKE_IMPORT, "<smoke import>", "exec")
