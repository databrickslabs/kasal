"""quickstart's steps: the checks, lookups and choices they make, and how they fail."""

import json
import subprocess
from types import SimpleNamespace

import pytest

# The template's ``scripts`` package is imported by the ``quickstart`` fixture; this
# import is what places the suite beside the exporter that ships it.
from src.services.export.databricks_app_exporter import TEMPLATE_DIR


def completed(stdout="", returncode=0, stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


class TestNodeVersion:
    @pytest.mark.parametrize(
        "version",
        ["v20.19.0", "v20.20.1", "v22.12.0", "v22.30.0", "v23.0.0", "v24.1.0"],
    )
    def test_vite_supported_versions_pass(self, quickstart, version):
        prerequisites = quickstart("quickstart_steps.prerequisites")
        assert prerequisites.node_version_problem(version) is None

    @pytest.mark.parametrize(
        "version, wanted, install",
        [
            ("v20.18.0", "20.19+", "nvm install 20  (to get latest 20.x)"),
            ("v22.11.0", "22.12+", "nvm install 22  (to get latest 22.x)"),
            ("v18.19.0", "20.19+", "nvm install 22"),
        ],
    )
    def test_old_versions_name_the_minimum(self, quickstart, version, wanted, install):
        problem = quickstart("quickstart_steps.prerequisites").node_version_problem(
            version
        )
        assert f"is too old for Vite (requires {wanted})" in problem
        assert problem.endswith(f"Run: {install}")

    def test_the_odd_release_is_refused(self, quickstart):
        problem = quickstart("quickstart_steps.prerequisites").node_version_problem(
            "v21.7.0"
        )
        assert "odd-numbered release" in problem

    def test_output_that_is_not_a_version_is_not_judged(self, quickstart):
        prerequisites = quickstart("quickstart_steps.prerequisites")
        assert prerequisites.node_version_problem("nightly") is None

    def test_a_failing_node_binary_is_not_judged(self, quickstart, monkeypatch):
        prerequisites = quickstart("quickstart_steps.prerequisites")
        monkeypatch.setattr(prerequisites, "command_exists", lambda cmd: True)

        def broken(cmd):
            raise subprocess.CalledProcessError(1, cmd)

        monkeypatch.setattr(prerequisites, "get_command_output", broken)
        assert prerequisites.check_node_version() is None


class TestPrerequisites:
    def test_a_tool_whose_version_cannot_be_read_still_counts_as_installed(
        self, quickstart, monkeypatch, capsys
    ):
        prerequisites = quickstart("quickstart_steps.prerequisites")
        monkeypatch.setattr(prerequisites, "command_exists", lambda cmd: cmd != "npm")

        def version(cmd):
            if cmd[0] == "uv":
                raise FileNotFoundError(cmd[0])
            return f"{cmd[0]} 1.0"

        monkeypatch.setattr(prerequisites, "get_command_output", version)
        found = prerequisites.check_prerequisites()

        assert found == {"uv": True, "node": True, "npm": False, "databricks": True}
        out = capsys.readouterr().out
        assert "✓ uv is installed\n" in out
        assert "✓ node is installed: node 1.0" in out
        assert "npm is not installed" in out

    def test_a_missing_tool_exits_with_install_instructions(
        self, quickstart, monkeypatch, capsys
    ):
        prerequisites = quickstart("quickstart_steps.prerequisites")
        monkeypatch.setattr(
            prerequisites,
            "check_prerequisites",
            lambda: {"uv": True, "node": True, "npm": True, "databricks": False},
        )
        with pytest.raises(SystemExit) as exit_:
            prerequisites.require_prerequisites()
        assert exit_.value.code == 1
        assert "Databricks CLI - Install with" in capsys.readouterr().out


class TestAuth:
    def test_profiles_are_read_from_the_cli_table(self, quickstart, monkeypatch):
        auth = quickstart("quickstart_steps.auth")
        table = "Name  Host  Valid\nDEFAULT  https://example.com  YES\n\ndev  https://example.com  NO\n"
        monkeypatch.setattr(auth, "run_command", lambda *a, **k: completed(table))
        assert [p["name"] for p in auth.get_databricks_profiles()] == ["DEFAULT", "dev"]

    def test_no_cli_means_no_profiles(self, quickstart, monkeypatch):
        auth = quickstart("quickstart_steps.auth")

        def missing(*a, **k):
            raise FileNotFoundError("databricks")

        monkeypatch.setattr(auth, "run_command", missing)
        assert auth.get_databricks_profiles() == []
        assert auth.validate_profile("DEFAULT") is False

    @pytest.mark.parametrize(
        "stdout, host",
        [
            (
                json.dumps({"env": {"DATABRICKS_HOST": "https://example.com/"}}),
                "https://example.com",
            ),
            ("not json", ""),
            (json.dumps(["unexpected"]), ""),
        ],
    )
    def test_the_host_comes_from_auth_env(self, quickstart, monkeypatch, stdout, host):
        auth = quickstart("quickstart_steps.auth")
        monkeypatch.setattr(auth, "run_command", lambda *a, **k: completed(stdout))
        assert auth.get_databricks_host("DEFAULT") == host

    def test_a_workspace_that_cannot_say_who_you_are_exits(
        self, quickstart, monkeypatch, capsys
    ):
        auth = quickstart("quickstart_steps.auth")

        def me():
            raise PermissionError("token expired")

        client = SimpleNamespace(current_user=SimpleNamespace(me=me))
        monkeypatch.setattr(auth, "get_workspace_client", lambda profile: client)
        with pytest.raises(SystemExit):
            auth.get_databricks_username("DEFAULT")
        err = capsys.readouterr()
        assert "Failed to get Databricks username: token expired" in err.err
        assert "Troubleshooting tips" in err.out


class FakeExperiments:
    def __init__(self, existing=None, refuse=0):
        self.existing = existing or {}
        self.refuse = refuse
        self.created = []

    def get_experiment(self, experiment_id):
        if experiment_id not in self.existing:
            raise LookupError  # not an SDK error: must not be swallowed
        return SimpleNamespace(
            experiment=SimpleNamespace(name=self.existing[experiment_id])
        )

    def create_experiment(self, name):
        if self.refuse:
            self.refuse -= 1
            raise OSError(f"{name} already exists")
        self.created.append(name)
        return SimpleNamespace(experiment_id="exp-1")


class TestExperiment:
    def test_a_taken_name_is_retried_with_a_suffix(self, quickstart, monkeypatch):
        experiment = quickstart("quickstart_steps.experiment")
        experiments = FakeExperiments(refuse=1)
        client = SimpleNamespace(experiments=experiments)
        monkeypatch.setattr(experiment, "get_workspace_client", lambda p: client)

        name, experiment_id = experiment.create_mlflow_experiment("DEFAULT", "u@x")

        assert experiment_id == "exp-1"
        assert name.startswith("/Users/u@x/agents-on-apps-")
        assert experiments.created == [name]

    def test_the_experiment_in_env_is_reused(self, quickstart, monkeypatch, tmp_path):
        experiment = quickstart("quickstart_steps.experiment")
        (tmp_path / ".env").write_text("MLFLOW_EXPERIMENT_ID=e7\n")
        experiments = FakeExperiments(existing={"e7": "/Users/u/old"})
        client = SimpleNamespace(experiments=experiments)
        monkeypatch.setattr(experiment, "get_workspace_client", lambda p: client)

        assert experiment.create_mlflow_experiment("DEFAULT", "u") == (
            "/Users/u/old",
            "e7",
        )
        assert experiments.created == []

    def test_a_bug_while_reading_the_experiment_is_not_swallowed(
        self, quickstart, monkeypatch, tmp_path
    ):
        experiment = quickstart("quickstart_steps.experiment")
        (tmp_path / ".env").write_text("MLFLOW_EXPERIMENT_ID=e7\n")
        client = SimpleNamespace(experiments=FakeExperiments())
        monkeypatch.setattr(experiment, "get_workspace_client", lambda p: client)

        with pytest.raises(LookupError):
            experiment.create_mlflow_experiment("DEFAULT", "u")

    def test_the_bound_apps_experiment_wins(self, quickstart, monkeypatch, tmp_path):
        experiment = quickstart("quickstart_steps.experiment")
        client = SimpleNamespace(experiments=FakeExperiments(existing={"a1": "/A"}))
        monkeypatch.setattr(experiment, "get_workspace_client", lambda p: client)
        written = []
        monkeypatch.setattr(
            experiment, "update_databricks_yml_experiment", written.append
        )
        monkeypatch.setattr(
            experiment,
            "create_mlflow_experiment",
            lambda *a: pytest.fail("must not create"),
        )

        assert experiment.setup_experiment("DEFAULT", "u", "a1") == ("/A", "a1")
        assert written == ["a1"]
        assert "MLFLOW_EXPERIMENT_ID=a1" in (tmp_path / ".env").read_text()


ENDPOINT = "projects/p/branches/b/endpoints/primary"


class TestLakebaseApi:
    def api(self, monkeypatch, module, responses):
        calls = []

        def fake(profile, path):
            calls.append(path)
            return responses.get(path, completed(returncode=1, stderr="Error: 404"))

        monkeypatch.setattr(module, "databricks_api_get", fake)
        return calls

    def test_an_endpoint_resolves_its_branch_host_and_database(
        self, quickstart, monkeypatch
    ):
        api = quickstart("quickstart_steps.lakebase_api")
        endpoint = {
            "parent": "projects/p/branches/b",
            "status": {"hosts": {"host": "h"}},
        }
        calls = self.api(
            monkeypatch,
            api,
            {
                f"/api/2.0/postgres/{ENDPOINT}": completed(json.dumps(endpoint)),
                "/api/2.0/postgres/projects/p/branches/b/databases": completed(
                    json.dumps({"databases": [{"name": "d"}]})
                ),
            },
        )
        assert api.validate_lakebase_autoscaling_endpoint("DEFAULT", ENDPOINT) == {
            "endpoint": ENDPOINT,
            "host": "h",
            "branch": "projects/p/branches/b",
            "database": "d",
        }
        assert calls[0] == f"/api/2.0/postgres/{ENDPOINT}"

    def test_a_legacy_short_name_uses_the_endpoints_path(self, quickstart, monkeypatch):
        api = quickstart("quickstart_steps.lakebase_api")
        calls = self.api(monkeypatch, api, {})
        assert api.validate_lakebase_autoscaling_endpoint("DEFAULT", "ep1") is None
        assert calls == ["/api/2.0/postgres/endpoints/ep1"]

    @pytest.mark.parametrize(
        "stderr, message",
        [
            ("Error: 404", "endpoint 'ep1' not found"),
            ("PERMISSION_DENIED", "No permission to access Lakebase endpoint 'ep1'"),
            ("boom", "Failed to validate Lakebase endpoint: boom"),
        ],
    )
    def test_a_failed_lookup_says_why(
        self, quickstart, monkeypatch, capsys, stderr, message
    ):
        api = quickstart("quickstart_steps.lakebase_api")
        monkeypatch.setattr(
            api,
            "databricks_api_get",
            lambda *a: completed(returncode=1, stderr=stderr),
        )
        assert api.validate_lakebase_autoscaling_endpoint("DEFAULT", "ep1") is None
        assert message in capsys.readouterr().err

    def test_an_endpoint_without_a_branch_is_refused(
        self, quickstart, monkeypatch, capsys
    ):
        api = quickstart("quickstart_steps.lakebase_api")
        monkeypatch.setattr(api, "databricks_api_get", lambda *a: completed("{}"))
        assert api.validate_lakebase_autoscaling_endpoint("DEFAULT", "ep1") is None
        assert "missing 'parent' field" in capsys.readouterr().err

    def test_a_failed_create_operation_is_reported_with_its_cause(
        self, quickstart, monkeypatch
    ):
        """The SDK's waiter raises a bare Exception for a failed operation; only the
        wait is translated, and the original stays attached."""
        api = quickstart("quickstart_steps.lakebase_api")
        failure = Exception("operation failed: [QUOTA] too many projects")
        operation = SimpleNamespace(wait=lambda: (_ for _ in ()).throw(failure))

        with pytest.raises(api.LakebaseOperationError) as raised:
            api._wait_for(operation)
        assert raised.value.__cause__ is failure
        assert str(raised.value) == str(failure)

    def test_a_failed_create_exits_with_the_message(
        self, quickstart, monkeypatch, capsys
    ):
        api = quickstart("quickstart_steps.lakebase_api")
        monkeypatch.setattr(api, "get_workspace_client", lambda p: object())

        def fail(w, name):
            raise api.LakebaseOperationError("operation failed: [QUOTA] too many")

        monkeypatch.setattr(api, "_create_project_and_branch", fail)
        with pytest.raises(SystemExit):
            api.create_lakebase_instance("DEFAULT", "proj")
        assert (
            "Failed to create Lakebase instance: operation failed: [QUOTA] too many"
            in capsys.readouterr().err
        )


class TestChooseLakebase:
    @pytest.fixture
    def setup(self, quickstart, monkeypatch):
        module = quickstart("quickstart_steps.lakebase_setup")
        calls = []
        monkeypatch.setattr(
            module,
            "setup_lakebase",
            lambda *a, **k: calls.append((a, k)) or {"type": "provisioned"},
        )
        return module, calls

    def test_a_flag_always_sets_lakebase_up_afresh(self, setup, monkeypatch):
        module, calls = setup
        monkeypatch.setattr(
            module, "get_existing_lakebase_config", lambda: pytest.fail("reused")
        )
        flags = module.LakebaseFlags(provisioned_name="db1")
        assert module.choose_lakebase("P", "u", flags, True, False) == {
            "type": "provisioned"
        }
        assert calls == [(("P", "u", flags), {"purpose": "memory"})]

    def test_memory_reuses_a_valid_lakebase_from_env(
        self, setup, monkeypatch, tmp_path
    ):
        module, calls = setup
        (tmp_path / ".env").write_text("LAKEBASE_INSTANCE_NAME=db1\n")
        monkeypatch.setattr(module, "validate_lakebase_config", lambda p, c: True)
        assert module.choose_lakebase(
            "P", "u", module.LakebaseFlags(), True, False
        ) == {"type": "provisioned", "instance_name": "db1"}
        assert calls == []

    def test_skipping_leaves_an_optional_lakebase_out(self, setup):
        module, calls = setup
        assert (
            module.choose_lakebase("P", "u", module.LakebaseFlags(), False, True)
            is None
        )
        assert calls == []

    def test_chat_history_lakebase_can_be_declined(self, setup, monkeypatch):
        module, calls = setup
        monkeypatch.setattr("builtins.input", lambda prompt: "n")
        assert (
            module.choose_lakebase("P", "u", module.LakebaseFlags(), False, False)
            is None
        )
        assert calls == []

    def test_a_template_that_names_lakebase_needs_it_for_memory(
        self, quickstart, tmp_path
    ):
        module = quickstart("quickstart_steps.lakebase_setup")
        assert module.lakebase_memory_required(module.LakebaseFlags()) is False
        (tmp_path / "databricks.yml").write_text("- name: LAKEBASE_INSTANCE_NAME\n")
        assert module.lakebase_memory_required(module.LakebaseFlags()) is True
        assert (TEMPLATE_DIR / "scripts" / "quickstart.py").is_file()
