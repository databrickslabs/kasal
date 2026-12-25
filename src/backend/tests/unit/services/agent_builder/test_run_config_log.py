"""What a crew run logs about its configuration, and that logging never raises."""

import logging
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.services.agent_builder.run_config_log import (
    crew_model,
    crew_name,
    inputs_line,
    llm_label,
    log_crew_plan,
    log_run_received,
)

EXECUTION_ID = "exec-1"
BACKEND_ROOT = Path(__file__).resolve().parents[4]


def _engine_config(**overrides):
    """The shape ``kasal_service`` hands the crew subprocess."""
    config = {
        "agents": [
            {
                "id": "a1",
                "role": "Researcher",
                "goal": "Find things",
                "llm": "databricks-model",
                "knowledge_sources": [{"fileInfo": {"filename": "notes.md"}}],
            }
        ],
        "tasks": [
            {
                "id": "t1",
                "description": "x" * 150,
                "agent": "a1",
                "expected_output": "A report",
            }
        ],
        "inputs": {"topic": "AI"},
        "model": "run-model",
        "run_name": None,
        "execution_id": EXECUTION_ID,
        "crew": {"name": "Default Crew", "model": "crew-model", "process": "parallel"},
        "tool_configs": {"SomeTool": {"api_key": "plain-secret"}},
    }
    config.update(overrides)
    return config


@pytest.fixture
def logger():
    log = logging.getLogger("tests.run_config_log")
    log.setLevel(logging.INFO)
    return log


def _messages(caplog):
    return [record.getMessage() for record in caplog.records]


class TestReads:
    def test_the_crew_section_names_the_crew(self):
        assert crew_name(_engine_config()) == "Default Crew"

    def test_the_run_name_is_the_fallback(self):
        assert crew_name({"run_name": "Weekly report"}) == "Weekly report"

    def test_a_crew_with_no_name_is_unnamed(self):
        assert crew_name({"crew": "not a section", "run_name": " "}) == "Unnamed"

    def test_the_run_model_wins_over_the_crew_section(self):
        assert crew_model(_engine_config()) == "run-model"

    def test_the_crew_section_model_is_the_fallback(self):
        assert crew_model({"crew": {"model": "crew-model"}}) == "crew-model"

    def test_no_model_reads_as_default(self):
        assert crew_model({"model": None}) == "default"

    @pytest.mark.parametrize(
        "llm, label",
        [
            ("databricks-model", "databricks-model"),
            ({"model": "m", "temperature": 0.2}, "m (temp: 0.2)"),
            ({}, "default (temp: default)"),
            (42, "int"),
        ],
    )
    def test_llm_label(self, llm, label):
        assert llm_label(llm) == label


class TestInputs:
    def test_no_inputs_logs_nothing(self):
        assert inputs_line(None) is None
        assert inputs_line({}) is None

    def test_a_string_is_logged_as_it_is(self):
        assert inputs_line("raw") == "Inputs (string): raw"

    def test_credential_strings_are_masked(self):
        line = inputs_line({"topic": "AI", "api_key": "plain-secret"})
        assert "plain-secret" not in line
        assert '"topic": "AI"' in line

    def test_a_value_json_cannot_encode_is_logged_as_text(self):
        line = inputs_line({"when": object})
        assert line.startswith("Inputs: ")


class TestRunReceived:
    def test_it_logs_the_crew_from_where_the_engine_config_keeps_it(
        self, logger, caplog
    ):
        group = SimpleNamespace(primary_group_id="g-1")
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_run_received(
                logger, EXECUTION_ID, _engine_config(), {"topic": "AI"}, group
            )
        messages = _messages(caplog)
        assert "[JOB_CONFIGURATION] Crew: Default Crew" in messages
        # The old record read a top-level "process" that the engine config
        # never has, so a parallel crew logged as sequential.
        assert "[JOB_CONFIGURATION] Process: parallel, model: run-model" in messages
        assert "[JOB_CONFIGURATION] Agents: 1, tasks: 1" in messages
        assert "[JOB_CONFIGURATION] Group ID: g-1" in messages
        assert '[JOB_CONFIGURATION] Inputs: {"topic": "AI"}' in messages

    def test_it_logs_the_config_keys_and_never_the_values(self, logger, caplog):
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_run_received(logger, EXECUTION_ID, _engine_config(), None, None)
        text = "\n".join(_messages(caplog))
        assert "tool_configs" in text
        assert "plain-secret" not in text

    def test_a_config_that_is_not_a_dict_is_reported(self, logger, caplog):
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_run_received(logger, EXECUTION_ID, ["not", "a", "dict"], None, None)
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert [r.getMessage() for r in errors] == [
            "[JOB_CONFIGURATION] crew_config is not a dict: list"
        ]
        assert "[JOB_CONFIGURATION] Group ID: N/A" in _messages(caplog)


class TestCrewPlan:
    def test_it_logs_each_agent_and_task(self, logger, caplog):
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_crew_plan(logger, EXECUTION_ID, _engine_config())
        messages = _messages(caplog)
        assert "[JOB_CONFIGURATION]   Agent 1 (a1): Researcher" in messages
        assert "[JOB_CONFIGURATION]     Knowledge Sources: 1" in messages
        assert "[JOB_CONFIGURATION]     LLM: databricks-model" in messages
        assert f"[JOB_CONFIGURATION]   Task 1: {'x' * 100}" in messages
        assert "[JOB_CONFIGURATION]     Agent: a1" in messages

    def test_malformed_entries_log_placeholders_instead_of_raising(
        self, logger, caplog
    ):
        config = {
            "agents": [
                "not a dict",
                {"role": None, "knowledge_sources": "x", "llm": None},
            ],
            "tasks": [{"description": 7, "expected_output": ["a"]}],
        }
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_crew_plan(logger, EXECUTION_ID, config)
        messages = _messages(caplog)
        assert "[JOB_CONFIGURATION] Number of Agents: 1" in messages
        assert "[JOB_CONFIGURATION]   Agent 1 (no id): Unknown Role" in messages
        assert "[JOB_CONFIGURATION]     Knowledge Sources: None" in messages
        assert "[JOB_CONFIGURATION]   Task 1: No description" in messages
        assert "[JOB_CONFIGURATION]     Expected Output: Not specified" in messages

    def test_a_credential_in_a_knowledge_source_is_masked(self, logger, caplog):
        agent = {"role": "r", "knowledge_sources": [{"token": "plain-secret"}]}
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_crew_plan(logger, EXECUTION_ID, {"agents": [agent], "tasks": []})
        assert "plain-secret" not in "\n".join(_messages(caplog))

    def test_a_config_that_is_not_a_dict_is_reported(self, logger, caplog):
        with caplog.at_level(logging.INFO, logger=logger.name):
            log_crew_plan(logger, EXECUTION_ID, None)
        assert _messages(caplog)[-1] == (
            "[JOB_CONFIGURATION] crew_config is not a dict: NoneType"
        )


def test_a_fresh_interpreter_imports_it_without_the_engine():
    """The crew subprocess imports this before its engine is set up."""
    probe = (
        "import sys, src.services.agent_builder.run_config_log; "
        "print(any(m.startswith('src.services.execution.runtime') "
        "for m in sys.modules))"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        cwd=BACKEND_ROOT,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"
