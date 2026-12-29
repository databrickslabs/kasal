"""DatabricksAppExporter: the rendered bundle's tree and validity, and what it bakes into the app config."""

import ast
import json

import pytest
import yaml

from src.services.export.databricks_app_exporter import TEMPLATE_DIR

from .support import TOKEN_RE, exported_files


class TestExportedBundleStructure:
    """The rendered bundle: its tree, no cruft or leftover tokens, valid Python and YAML, and its metadata."""

    @pytest.mark.asyncio
    async def test_returns_expected_structure(self, exporter, crew_data):
        result = await exporter.export(crew_data, {})
        assert result["crew_id"] == "crew-123"
        assert result["crew_name"] == "Research Crew"
        assert result["export_format"] == "databricks_app"
        assert result["files"] and result["metadata"]
        assert "generated_at" in result and "size_bytes" in result

    @pytest.mark.asyncio
    async def test_reference_tree_present(self, exporter, crew_data):
        """The export ships the deploy-critical skeleton + generated config."""
        files = exported_files(await exporter.export(crew_data, {}))
        for required in [
            "app.yaml",
            "databricks.yml",
            "pyproject.toml",
            "README.md",
            ".gitignore",
            ".env.example",
            "agent_server/agent.py",
            "agent_server/conversation.py",
            "agent_server/start_server.py",
            "agent_server/utils.py",
            "agent_server/otel.py",
            "scripts/start_app.py",
            "config/agents.yaml",
            "config/tasks.yaml",
        ]:
            assert required in files, f"missing {required}"

    def test_template_tree_has_no_literal_manifests(self):
        """The bundled template must not contain literal app/bundle manifests.

        The Databricks Marketplace resolver recursively scans a listing's source
        tree for app manifests; a nested placeholder app.yaml/databricks.yml/
        pyproject.toml (full of {{TOKEN}}s) stalls it for 30s (DEADLINE_EXCEEDED).
        Manifests must ship with a `.template` suffix — the exporter strips it.
        """
        offenders = [
            p.relative_to(TEMPLATE_DIR).as_posix()
            for p in TEMPLATE_DIR.rglob("*")
            if p.is_file()
            and p.name in ("app.yaml", "app.yml", "databricks.yml", "pyproject.toml")
        ]
        assert (
            offenders == []
        ), f"scanner-discoverable manifests in template tree: {offenders}"
        for required in (
            "app.yaml.template",
            "databricks.yml.template",
            "pyproject.toml.template",
        ):
            assert (TEMPLATE_DIR / required).is_file(), f"missing {required}"

    @pytest.mark.asyncio
    async def test_cruft_not_shipped(self, exporter, crew_data):
        """AI-assistant guides, gallery manifest, skills, and CI are dropped."""
        files = exported_files(await exporter.export(crew_data, {}))
        for absent in [
            "AGENTS.md",
            "CLAUDE.md",
            "manifest.yaml",
            ".github/workflows/deploy.yml",
            ".claude/skills/deploy/SKILL.md",
        ]:
            assert absent not in files, f"unexpected file shipped: {absent}"
        assert not any(p.startswith(".claude/") for p in files)

    @pytest.mark.asyncio
    async def test_no_leftover_tokens(self, exporter, crew_data):
        for f in (await exporter.export(crew_data, {}))["files"]:
            leftover = TOKEN_RE.search(f["content"])
            assert not leftover, f"unrendered token {leftover.group()} in {f['path']}"

    @pytest.mark.asyncio
    async def test_rendered_python_is_valid(self, exporter, crew_data):
        for f in (await exporter.export(crew_data, {}))["files"]:
            if f["path"].endswith(".py"):
                ast.parse(f["content"], filename=f["path"])

    @pytest.mark.asyncio
    async def test_rendered_yaml_is_valid(self, exporter, crew_data):
        for f in (await exporter.export(crew_data, {}))["files"]:
            if f["path"].endswith((".yaml", ".yml")):
                yaml.safe_load(f["content"])

    @pytest.mark.asyncio
    async def test_rendered_json_is_valid(self, exporter, crew_data):
        """Includes frontend/src/baked.json, which is only JSON once rendered."""
        rendered = [
            f
            for f in (await exporter.export(crew_data, {}))["files"]
            if f["path"].endswith(".json")
        ]
        assert "frontend/src/baked.json" in {f["path"] for f in rendered}
        for f in rendered:
            json.loads(f["content"])

    @pytest.mark.asyncio
    async def test_skips_binary_junk_in_template_tree(self, exporter, crew_data):
        """A stray binary file (e.g. macOS .DS_Store) must not crash the export
        or leak into the output."""
        junk = TEMPLATE_DIR / ".DS_Store"
        junk.write_bytes(b"\x00\x80\x81 not utf-8 \xff")
        try:
            files = exported_files(await exporter.export(crew_data, {}))
        finally:
            junk.unlink(missing_ok=True)
        assert ".DS_Store" not in files
        # Export still produced a valid project.
        ast.parse(files["agent_server/agent.py"])

    @pytest.mark.asyncio
    async def test_metadata_counts_and_names(self, exporter, crew_data):
        meta = (await exporter.export(crew_data, {}))["metadata"]
        assert meta["agents_count"] == 1
        assert meta["tasks_count"] == 1
        assert meta["sanitized_name"] == "research_crew"
        assert meta["app_name"] == "research-crew"
        assert meta["bundle_name"] == "research_crew"
        assert meta["input_key"] == "topic"

    @pytest.mark.asyncio
    async def test_app_name_is_valid_databricks_name(self, exporter):
        crew = {"id": "1", "name": "My Crew!! 2025", "agents": [], "tasks": []}
        result = await exporter.export(crew, {})
        assert result["metadata"]["app_name"] == "my-crew-2025"
        db = yaml.safe_load(exported_files(result)["databricks.yml"])
        bundle = result["metadata"]["bundle_name"]
        assert db["resources"]["apps"][bundle]["name"] == "my-crew-2025"


class TestExportedAppConfig:
    """What the export bakes into app.yaml, pyproject.toml and the crew config."""

    @pytest.mark.asyncio
    async def test_deploy_env_threaded_into_app_yaml(self, exporter, crew_data):
        """Experiment id + catalog/schema selections land in app.yaml env."""
        opts = {
            "experiment_id": "1234567890",
            "databricks_catalog": "main",
            "databricks_schema": "agents",
        }
        app_yaml = exported_files(await exporter.export(crew_data, opts))["app.yaml"]
        assert "MLFLOW_EXPERIMENT_ID" in app_yaml and "1234567890" in app_yaml
        assert "DATABRICKS_CATALOG" in app_yaml and "main" in app_yaml
        assert "DATABRICKS_SCHEMA" in app_yaml and "agents" in app_yaml

    @pytest.mark.asyncio
    async def test_catalog_schema_default_from_crew_data(self, exporter, crew_data):
        """Plain export falls back to the workspace's configured catalog/schema."""
        crew = dict(crew_data, databricks_catalog="uc_cat", databricks_schema="uc_sch")
        app_yaml = exported_files(await exporter.export(crew, {}))["app.yaml"]
        assert "uc_cat" in app_yaml and "uc_sch" in app_yaml

    @pytest.mark.asyncio
    async def test_litellm_dependency_present(self, exporter, crew_data):
        """CrewAI needs LiteLLM to talk to databricks/ models — it must be shipped."""
        pyproject = exported_files(await exporter.export(crew_data, {}))[
            "pyproject.toml"
        ]
        assert "litellm" in pyproject

    @pytest.mark.asyncio
    async def test_app_yaml_uses_uv_start_app(self, exporter, crew_data):
        """The faithful template runs via `uv run start-app`, not raw uvicorn."""
        app_yaml = exported_files(await exporter.export(crew_data, {}))["app.yaml"]
        assert "start-app" in app_yaml and "uv" in app_yaml

    @pytest.mark.asyncio
    async def test_input_key_detected_from_placeholder(self, exporter, crew_data):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "INPUT_KEY = 'topic'" in agent

    @pytest.mark.asyncio
    async def test_pins_compatible_crewai_and_litellm(self, exporter, crew_data):
        """The app ships no lockfile, so crewai + litellm must be pinned to the
        tested pair — loose floors resolve a mismatch where crewai's LiteLLM
        fallback fails ("LiteLLM fallback package is not installed")."""
        pyproject = exported_files(await exporter.export(crew_data, {}))[
            "pyproject.toml"
        ]
        assert "crewai[tools]==1.14.5" in pyproject
        assert "litellm==1.74.9" in pyproject

    @pytest.mark.asyncio
    async def test_obo_toggle(self, exporter, crew_data):
        on = exported_files(
            await exporter.export(crew_data, {"include_obo_auth": True})
        )
        off = exported_files(
            await exporter.export(crew_data, {"include_obo_auth": False})
        )
        assert "ENABLE_OBO = True" in on["agent_server/llm_factory.py"]
        assert "ENABLE_OBO = False" in off["agent_server/llm_factory.py"]

    @pytest.mark.asyncio
    async def test_model_override_applied(self, exporter, crew_data):
        files = exported_files(
            await exporter.export(crew_data, {"model_override": "databricks-gpt-5"})
        )
        assert "MODEL_OVERRIDE = 'databricks-gpt-5'" in files["agent_server/agent.py"]

    @pytest.mark.asyncio
    async def test_no_model_override_keeps_none(self, exporter, crew_data):
        files = exported_files(await exporter.export(crew_data, {}))
        assert "MODEL_OVERRIDE = None" in files["agent_server/agent.py"]

    @pytest.mark.asyncio
    async def test_tasks_yaml_maps_agent(self, exporter, crew_data):
        tasks_cfg = yaml.safe_load(
            exported_files(await exporter.export(crew_data, {}))["config/tasks.yaml"]
        )
        assert tasks_cfg["research_task"]["agent"] == "researcher"

    @pytest.mark.asyncio
    async def test_app_creates_uc_bound_experiment_for_tracing(
        self, exporter, crew_data
    ):
        """The app OWNS its experiment and creates it bound to Unity Catalog at
        creation (the only way to get UC trace storage — it can't be added to an
        existing experiment). Needs the SQL warehouse to provision the tables."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Experiment created by NAME with a UnityCatalog trace location.
        assert "MLFLOW_EXPERIMENT_NAME" in agent
        assert "trace_location=UnityCatalog(" in agent
        assert "table_prefix=_TRACE_TABLE_PREFIX" in agent
        # Warehouse set before set_experiment provisions the tables.
        assert 'os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"]' in agent
        # The deprecated destination API must not be used.
        assert "set_destination" not in agent
        assert "UCSchemaLocation" not in agent
