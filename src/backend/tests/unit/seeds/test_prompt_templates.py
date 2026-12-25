"""
Unit tests for prompt templates seed module.

Tests the DEFAULT_TEMPLATES data structure, template constants, and seed functions.
"""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from src.models.base import Base
from src.models.template import PromptTemplate
from src.seeds.errors import SeederIncomplete
from src.seeds.prompt_templates import (
    DEFAULT_TEMPLATES,
    DETECT_INTENT_TEMPLATE,
    GENERATE_AGENT_TEMPLATE,
    GENERATE_CONNECTIONS_TEMPLATE,
    GENERATE_CREW_TEMPLATE,
    GENERATE_JOB_NAME_TEMPLATE,
    GENERATE_TASK_TEMPLATE,
    GENERATE_TEMPLATES_TEMPLATE,
    seed,
    seed_async,
)


class TestDefaultTemplatesDataStructure:
    """Test cases for DEFAULT_TEMPLATES data integrity."""

    def test_default_templates_is_list(self):
        """Test that DEFAULT_TEMPLATES is a list."""
        assert isinstance(DEFAULT_TEMPLATES, list)

    def test_default_templates_not_empty(self):
        """Test that DEFAULT_TEMPLATES contains entries."""
        assert len(DEFAULT_TEMPLATES) > 0

    def test_required_fields_present(self):
        """Test that every template has the required fields."""
        required_fields = ["name", "description", "template", "is_active"]
        for tpl in DEFAULT_TEMPLATES:
            for field in required_fields:
                assert (
                    field in tpl
                ), f"Template '{tpl.get('name', 'unknown')}' missing field '{field}'"

    def test_field_types(self):
        """Test that template field types are correct."""
        for tpl in DEFAULT_TEMPLATES:
            assert isinstance(tpl["name"], str)
            assert isinstance(tpl["description"], str)
            assert isinstance(tpl["template"], str)
            assert isinstance(tpl["is_active"], bool)

    def test_expected_template_names(self):
        """Test that all expected template names are present."""
        names = [t["name"] for t in DEFAULT_TEMPLATES]
        expected = [
            "generate_agent",
            "generate_connections",
            "generate_job_name",
            "generate_task",
            "generate_templates",
            "generate_crew",
            "detect_intent",
        ]
        for expected_name in expected:
            assert expected_name in names, f"Missing template: {expected_name}"

    def test_unique_names(self):
        """Test that all template names are unique."""
        names = [t["name"] for t in DEFAULT_TEMPLATES]
        assert len(names) == len(set(names)), "Duplicate template names found"

    def test_all_active_by_default(self):
        """Test that all default templates are active."""
        for tpl in DEFAULT_TEMPLATES:
            assert (
                tpl["is_active"] is True
            ), f"Template '{tpl['name']}' should be active"

    def test_descriptions_not_empty(self):
        """Test that all templates have non-empty descriptions."""
        for tpl in DEFAULT_TEMPLATES:
            assert (
                len(tpl["description"].strip()) > 0
            ), f"Template '{tpl['name']}' has empty description"

    def test_template_content_not_empty(self):
        """Test that all template content strings are non-trivial."""
        for tpl in DEFAULT_TEMPLATES:
            assert (
                len(tpl["template"].strip()) > 50
            ), f"Template '{tpl['name']}' has suspiciously short content"


class TestTemplateConstants:
    """Test cases for individual template constant strings."""

    def test_all_constants_are_non_empty_strings(self):
        """Test that all template constants are non-empty strings."""
        constants = [
            GENERATE_AGENT_TEMPLATE,
            GENERATE_CONNECTIONS_TEMPLATE,
            GENERATE_JOB_NAME_TEMPLATE,
            GENERATE_TASK_TEMPLATE,
            GENERATE_TEMPLATES_TEMPLATE,
            GENERATE_CREW_TEMPLATE,
            DETECT_INTENT_TEMPLATE,
        ]
        for const in constants:
            assert isinstance(const, str)
            assert len(const.strip()) > 0

    def test_agent_template_has_json_instructions(self):
        """Test generate agent template instructs single valid-JSON output."""
        # The slimmed template folds the old "CRITICAL OUTPUT INSTRUCTIONS"
        # block into an inline "single valid JSON object — no markdown" directive.
        assert "valid JSON" in GENERATE_AGENT_TEMPLATE
        assert "JSON" in GENERATE_AGENT_TEMPLATE

    def test_connections_template_structure(self):
        """Test generate connections template has expected structure."""
        assert "assignments" in GENERATE_CONNECTIONS_TEMPLATE
        assert "dependencies" in GENERATE_CONNECTIONS_TEMPLATE

    def test_job_name_template_concise(self):
        """Test generate job name template asks for concise output."""
        assert "concise" in GENERATE_JOB_NAME_TEMPLATE
        assert "2-4 words" in GENERATE_JOB_NAME_TEMPLATE

    def test_task_template_has_json_schema(self):
        """Test generate task template includes its JSON schema fields."""
        # The slimmed template drops the "advanced_config" mention (the platform
        # now fills those defaults) but still pins the core task schema fields.
        assert "expected_output" in GENERATE_TASK_TEMPLATE
        assert "llm_guardrail" in GENERATE_TASK_TEMPLATE

    def test_templates_template_has_parameters(self):
        """Test generate templates template contains placeholder parameters."""
        assert "{role}" in GENERATE_TEMPLATES_TEMPLATE
        assert "{goal}" in GENERATE_TEMPLATES_TEMPLATE
        assert "{backstory}" in GENERATE_TEMPLATES_TEMPLATE
        assert "{input}" in GENERATE_TEMPLATES_TEMPLATE
        assert "{context}" in GENERATE_TEMPLATES_TEMPLATE

    def test_crew_template_has_agents_and_tasks(self):
        """Test generate crew template contains agents and tasks structures."""
        assert "agents" in GENERATE_CREW_TEMPLATE
        assert "tasks" in GENERATE_CREW_TEMPLATE
        # Slimmed template states the JSON-only contract inline rather than under
        # a "CRITICAL OUTPUT INSTRUCTIONS" header.
        assert "valid JSON" in GENERATE_CREW_TEMPLATE

    def test_detect_intent_template_has_categories(self):
        """Test detect intent template contains all intent categories."""
        expected_intents = [
            "generate_task",
            "generate_agent",
            "generate_crew",
            "execute_crew",
            "configure_crew",
            "unknown",
        ]
        for intent in expected_intents:
            assert intent in DETECT_INTENT_TEMPLATE

    def test_json_templates_mention_json(self):
        """Test that JSON-returning templates reference JSON format."""
        json_templates = [
            GENERATE_AGENT_TEMPLATE,
            GENERATE_CONNECTIONS_TEMPLATE,
            GENERATE_TASK_TEMPLATE,
            GENERATE_CREW_TEMPLATE,
            DETECT_INTENT_TEMPLATE,
        ]
        for tpl in json_templates:
            assert "JSON" in tpl or "json" in tpl


class TestSeedAsyncOnARealDatabase:
    """seed_async against a real SQLite file: one read, one commit."""

    @pytest.fixture
    def db(self, tmp_path, monkeypatch):
        path = tmp_path / "templates.db"
        sync = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(sync, tables=[PromptTemplate.__table__])
        sync.dispose()
        engine = create_async_engine(f"sqlite+aiosqlite:///{path}", poolclass=NullPool)
        statements = []
        event.listen(
            engine.sync_engine,
            "before_cursor_execute",
            lambda conn, cursor, sql, *rest: statements.append(sql),
        )
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        opened = []

        @asynccontextmanager
        async def open_session():
            opened.append(1)
            async with sessions() as session:
                yield session

        monkeypatch.setattr(
            "src.seeds.prompt_templates.async_session_factory", open_session
        )
        return sessions, statements, opened

    async def _rows(self, sessions):
        async with sessions() as s:
            result = await s.execute(select(PromptTemplate).order_by(PromptTemplate.id))
            return list(result.scalars().all())

    @pytest.mark.asyncio
    async def test_an_empty_database_gets_every_template_in_one_read(self, db):
        sessions, statements, opened = db

        await seed_async()
        reads = [s for s in statements if s.lstrip().upper().startswith("SELECT")]

        assert len(reads) == 1
        assert opened == [1]
        rows = await self._rows(sessions)
        assert sorted(r.name for r in rows) == sorted(
            t["name"] for t in DEFAULT_TEMPLATES
        )
        assert all(r.group_id is None for r in rows)

    @pytest.mark.asyncio
    async def test_an_existing_row_gets_the_shipped_text_and_keeps_is_active(self, db):
        sessions, _, _ = db
        first = DEFAULT_TEMPLATES[0]
        async with sessions() as s:
            s.add(
                PromptTemplate(
                    name=first["name"],
                    description="old",
                    template="old text",
                    is_active=False,
                )
            )
            await s.commit()

        await seed_async()

        rows = [r for r in await self._rows(sessions) if r.name == first["name"]]
        assert len(rows) == 1
        assert rows[0].template == first["template"]
        assert rows[0].is_active is False

    @pytest.mark.asyncio
    async def test_a_repeated_global_name_refreshes_only_the_lowest_id(self, db):
        sessions, _, _ = db
        first = DEFAULT_TEMPLATES[0]
        async with sessions() as s:
            for text in ("lowest", "later"):
                s.add(
                    PromptTemplate(
                        name=first["name"],
                        description=text,
                        template=text,
                        is_active=True,
                    )
                )
            await s.commit()

        await seed_async()

        rows = [r for r in await self._rows(sessions) if r.name == first["name"]]
        assert [r.template for r in rows] == [first["template"], "later"]

    @pytest.mark.asyncio
    async def test_a_workspace_row_of_the_same_name_is_left_alone(self, db):
        sessions, _, _ = db
        first = DEFAULT_TEMPLATES[0]
        async with sessions() as s:
            s.add(
                PromptTemplate(
                    name=first["name"],
                    description="mine",
                    template="workspace text",
                    is_active=True,
                    group_id="ws_a",
                )
            )
            await s.commit()

        await seed_async()

        rows = [r for r in await self._rows(sessions) if r.name == first["name"]]
        by_group = {r.group_id: r.template for r in rows}
        assert by_group == {"ws_a": "workspace text", None: first["template"]}

    @pytest.mark.asyncio
    async def test_a_failed_commit_rolls_back_and_reports_the_seeder_incomplete(
        self, monkeypatch
    ):
        result = MagicMock()
        result.scalars.return_value = iter([])
        session = MagicMock()
        session.execute = AsyncMock(return_value=result)
        session.commit = AsyncMock(side_effect=SQLAlchemyError("disk full"))
        session.rollback = AsyncMock()

        @asynccontextmanager
        async def open_session():
            yield session

        monkeypatch.setattr(
            "src.seeds.prompt_templates.async_session_factory", open_session
        )

        with pytest.raises(SeederIncomplete):
            await seed_async()
        session.rollback.assert_awaited_once()


class TestSeedEntryPoint:
    """Test cases for the main seed() entry point."""

    @pytest.mark.asyncio
    async def test_seed_calls_seed_async(self):
        """Test that seed() delegates to seed_async()."""
        with patch(
            "src.seeds.prompt_templates.seed_async", new_callable=AsyncMock
        ) as mock:
            await seed()
            mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_seed_reraises_on_error(self):
        """seed() logs the failure and re-raises it for the runner to report."""
        with patch(
            "src.seeds.prompt_templates.seed_async", new_callable=AsyncMock
        ) as mock:
            mock.side_effect = Exception("Seed failure")
            with pytest.raises(Exception, match="Seed failure"):
                await seed()
            mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_seed_logs_traceback_on_error(self):
        """Test that seed() logs traceback information on error."""
        with patch(
            "src.seeds.prompt_templates.seed_async", new_callable=AsyncMock
        ) as mock_async:
            with patch("src.seeds.prompt_templates.logger") as mock_logger:
                mock_async.side_effect = Exception("Test error")
                with pytest.raises(Exception, match="Test error"):
                    await seed()

                mock_logger.info.assert_any_call(
                    "Starting prompt templates seeding process..."
                )
                # Should log the error
                assert mock_logger.error.call_count >= 1


class TestTaskTemplateToolCatalog:
    """Test cases for tool catalog and available tools in the task template."""

    def test_task_template_tool_catalog(self):
        """Test that GENERATE_TASK_TEMPLATE references key tools from the catalog.

        PerplexityTool/DatabricksKnowledgeSearchTool were removed from the
        task template's catalog (they remain in the crew-level template).
        """
        assert "GenieTool" in GENERATE_TASK_TEMPLATE
        assert "SerperDevTool" in GENERATE_TASK_TEMPLATE
        assert "ScrapeWebsiteTool" in GENERATE_TASK_TEMPLATE

    def test_task_template_available_tools_placeholder(self):
        """Test that GENERATE_TASK_TEMPLATE references 'Available tools' for assignment."""
        assert "Available tools" in GENERATE_TASK_TEMPLATE


class TestMainBlock:
    """Test the __main__ block (lines 974-975)."""

    def test_main_block_runs_seed(self):
        """Lines 974-975: __main__ block calls asyncio.run(seed())."""
        import runpy

        with patch("src.seeds.prompt_templates.seed", new_callable=AsyncMock):
            with patch("asyncio.run") as mock_asyncio_run:
                runpy.run_module(
                    "src.seeds.prompt_templates",
                    run_name="__main__",
                    alter_sys=False,
                )

                mock_asyncio_run.assert_called_once()
