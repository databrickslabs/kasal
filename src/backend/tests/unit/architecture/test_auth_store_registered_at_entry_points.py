"""Every process entry point registers the auth store before it can reach auth.

The auth chain is fail-closed: a process that never registers raises
``AuthStoreNotRegistered`` on its first auth read. This test keeps the list of
entry points honest. A new script, seeder or server that reaches Databricks auth
must be added here AND call ``register_service_auth_store()``.

The spawned crew and flow children register through
``subprocess_bootstrap.prepare_child_environment``, which both child entry points
call first; ``test_subprocess_bootstrap.py`` covers that path.
"""

import ast
import pathlib

import pytest

BACKEND = pathlib.Path(__file__).resolve().parents[3]

#: Process entry points, relative to the backend root, that register the store.
ENTRY_POINTS = {
    # the FastAPI app: uvicorn imports src.main:app, and the Apps entrypoint serves it
    "src/main.py": "module level",
    # the seeder CLI: seeders can reach Databricks auth
    "run_seeders.py": "in run_test",
    # maintenance and diagnostic scripts that import services reaching auth
    "scripts/diagnostics/ab_domain_context.py": "in main",
    "scripts/maintenance/list_unreviewed_powerbi_templates.py": "in _list",
}

#: Every module that imports the auth chain or its store must be an entry point or
#: be part of the library (under src/). Scripts outside the list must not reach it.
AUTH_IMPORTS = ("src.utils.databricks_auth", "src.utils.user_context")


def _calls_registration(path: pathlib.Path) -> bool:
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = (
            func.id
            if isinstance(func, ast.Name)
            else func.attr if isinstance(func, ast.Attribute) else None
        )
        if name == "register_service_auth_store":
            return True
    return False


@pytest.mark.parametrize("relative", sorted(ENTRY_POINTS))
def test_entry_point_registers_the_auth_store(relative):
    path = BACKEND / relative
    assert path.exists(), f"{relative} is listed as an entry point but is missing"
    assert _calls_registration(path), (
        f"{relative} ({ENTRY_POINTS[relative]}) must call register_service_auth_store() "
        "before its first auth read; without it every auth read raises "
        "AuthStoreNotRegistered."
    )


def test_main_registers_at_module_level():
    """Module level, so importing src.main (the server, tests) registers before any request."""
    tree = ast.parse((BACKEND / "src/main.py").read_text())
    module_calls = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
    ]
    names = {call.func.id for call in module_calls if isinstance(call.func, ast.Name)}
    assert "register_service_auth_store" in names


def test_scripts_that_reach_auth_are_listed():
    """A script importing the auth chain directly must be a listed entry point."""
    scripts = BACKEND / "scripts"
    offenders = []
    for path in sorted(scripts.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        text = path.read_text()
        if any(name in text for name in AUTH_IMPORTS):
            relative = str(path.relative_to(BACKEND))
            if relative not in ENTRY_POINTS:
                offenders.append(relative)
    assert not offenders, (
        "These scripts import the auth chain but do not register the auth store "
        f"(add them to ENTRY_POINTS and register): {offenders}"
    )
