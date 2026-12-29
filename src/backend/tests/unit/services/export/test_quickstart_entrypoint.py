"""``uv run quickstart``: the entry point runs the steps in order and ships with all of them."""

import ast

import pytest

from src.services.export.databricks_app_exporter import DatabricksAppExporter

CREW = {
    "id": "crew-1",
    "name": "Research Crew",
    "agents": [
        {"id": "a1", "name": "R", "role": "R", "goal": "Find", "backstory": "B"}
    ],
    "tasks": [
        {
            "id": "t1",
            "name": "research",
            "description": "Say hello",
            "expected_output": "a greeting",
            "agent_id": "a1",
        }
    ],
}


@pytest.fixture
def entrypoint(quickstart, monkeypatch):
    """``scripts.quickstart`` with every step replaced by a recorder."""
    module = quickstart("quickstart")
    lakebase_setup = quickstart("quickstart_steps.lakebase_setup")
    app_binding = quickstart("quickstart_steps.app_binding")
    calls = []

    def record(name, result=None):
        def step(*args, **kwargs):
            calls.append((name, args))
            return result

        monkeypatch.setattr(module, name, step)

    record("print_header")
    record("print_step")
    record("require_prerequisites")
    record("setup_env_file")
    record("setup_databricks_auth", "PROFILE")
    record("bind_existing_app", app_binding.AppBinding())
    record("announce_username", "user@example.com")
    record("setup_experiment", ("/Users/u/exp", "e1"))
    record("lakebase_memory_required", True)
    record("choose_lakebase", {"type": "provisioned", "instance_name": "db1"})
    record("update_databricks_yml_lakebase")
    record("print_summary")
    return SimpleRun(module, calls, record, lakebase_setup, app_binding)


class SimpleRun:
    def __init__(self, module, calls, record, lakebase_setup, app_binding):
        self.module = module
        self.calls = calls
        self.record = record
        self.lakebase_setup = lakebase_setup
        self.app_binding = app_binding

    def __call__(self, *argv):
        self.module.run(self.module.build_parser().parse_args(list(argv)))
        return [name for name, _ in self.calls if not name.startswith("print_")]

    def args_of(self, name):
        return next(args for step, args in self.calls if step == name)


def test_the_steps_run_in_order_with_the_flags(entrypoint):
    order = entrypoint(
        "--profile",
        "dev",
        "--host",
        "https://example.com",
        "--app-name",
        "my-app",
        "--lakebase-provisioned-name",
        "db1",
    )

    assert order == [
        "require_prerequisites",
        "setup_env_file",
        "setup_databricks_auth",
        "bind_existing_app",
        "announce_username",
        "setup_experiment",
        "lakebase_memory_required",
        "choose_lakebase",
        "update_databricks_yml_lakebase",
    ]
    assert entrypoint.args_of("setup_databricks_auth") == ("dev", "https://example.com")
    assert entrypoint.args_of("bind_existing_app") == ("PROFILE", "my-app")
    assert entrypoint.args_of("setup_experiment") == (
        "PROFILE",
        "user@example.com",
        None,
    )
    flags = entrypoint.lakebase_setup.LakebaseFlags(provisioned_name="db1")
    assert entrypoint.args_of("choose_lakebase") == (
        "PROFILE",
        "user@example.com",
        flags,
        True,
        False,
    )
    assert entrypoint.args_of("print_summary") == (
        "PROFILE",
        ("/Users/u/exp", "e1"),
        {"type": "provisioned", "instance_name": "db1"},
        True,
    )


def test_an_apps_lakebase_is_used_instead_of_choosing_one(entrypoint):
    bound = {"type": "autoscaling", "branch": "projects/p/branches/b"}
    entrypoint.record(
        "bind_existing_app",
        entrypoint.app_binding.AppBinding(lakebase_config=bound, experiment_id="e9"),
    )

    order = entrypoint("--skip-lakebase")

    assert "choose_lakebase" not in order
    assert entrypoint.args_of("announce_username") == ("PROFILE", True)
    assert entrypoint.args_of("setup_experiment")[2] == "e9"
    assert entrypoint.args_of("update_databricks_yml_lakebase") == (bound,)


def test_no_lakebase_leaves_databricks_yml_alone(entrypoint):
    entrypoint.record("choose_lakebase", None)
    assert "update_databricks_yml_lakebase" not in entrypoint("--skip-lakebase")


def test_ctrl_c_cancels_with_status_1(quickstart, monkeypatch, capsys):
    module = quickstart("quickstart")

    def interrupted(args):
        raise KeyboardInterrupt

    monkeypatch.setattr(module, "run", interrupted)
    monkeypatch.setattr("sys.argv", ["quickstart"])
    with pytest.raises(SystemExit) as exit_:
        module.main()
    assert exit_.value.code == 1
    assert "Setup cancelled." in capsys.readouterr().out


@pytest.mark.asyncio
async def test_the_export_ships_every_module_quickstart_imports():
    """The steps are separate modules now; a missing one breaks ``uv run quickstart``
    only in the customer's project, so check the exported tree itself."""
    result = await DatabricksAppExporter().export(dict(CREW), {})
    files = {f["path"]: f["content"] for f in result["files"]}
    scripts = {path: src for path, src in files.items() if path.startswith("scripts/")}

    imported = set()
    for source in scripts.values():
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
                "scripts."
            ):
                imported.add(node.module)

    assert "scripts.quickstart_steps.console" in imported
    missing = {
        module for module in imported if f"{module.replace('.', '/')}.py" not in files
    }
    assert not missing, f"imported by the exported scripts but not exported: {missing}"
    assert "scripts/quickstart_steps/__init__.py" in files
