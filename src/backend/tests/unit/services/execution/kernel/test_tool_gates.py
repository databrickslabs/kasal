"""The tool gates fail closed: no approval gate, no run.

Unit tests of ``install_tool_gates``, plus the flow subprocess end to end: the
real child entry, ``flow_builder.process_executor.run_flow_in_process``, runs in
a fresh interpreter (services/execution/CLAUDE.md: in-process tests can pass
while the spawned interpreter cannot). Only the flow body is replaced, by one
that records it ran. The crew path's twin is in
``agent_builder/test_process_crew_executor_run_in_process_mock_crew.py``.
"""

import base64
import json
import logging
import pathlib
import pickle
import subprocess
import sys
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

# all_models, not the models' own modules: importing it registers every table
# on Base, which create_all below needs.
from src.models.all_models import Base, ExecutionHistory
from src.services.execution.kernel import tool_gates
from src.utils.user_context import GroupContext

BACKEND = pathlib.Path(__file__).resolve().parents[5]
JOB_ID = "flow-gate-fails-closed"
WS = "ws-gate"


class TestInstallToolGates:
    def _install(self, approval=None, replay=None):
        logger = MagicMock(spec=logging.Logger)
        with (
            patch.object(
                tool_gates, "install_tool_approval_hook", approval or MagicMock()
            ),
            patch.object(
                tool_gates,
                "install_tool_replay_hook",
                replay or MagicMock(return_value=None),
            ),
        ):
            tool_gates.install_tool_gates("exec-1", None, logger, "[TEST]")
        return logger

    def test_an_approval_gate_that_cannot_be_installed_raises(self):
        replay = MagicMock()
        with pytest.raises(ImportError, match="hitl"):
            self._install(
                approval=MagicMock(side_effect=ImportError("hitl")), replay=replay
            )
        replay.assert_not_called()

    def test_the_approval_gate_is_logged_and_no_cassette_is_quiet(self):
        logger = self._install()
        logger.info.assert_called_once_with(
            "%s Tool approval hook installed for %s", "[TEST]", "exec-1"
        )

    def test_an_installed_cassette_is_logged(self):
        logger = self._install(replay=MagicMock(return_value=lambda: None))
        assert logger.info.call_count == 2


CHILD = r"""
import base64, json, os, pickle, sys
from unittest.mock import patch

import src.services.flow_builder.process_executor as entry  # the child entry
from src.services.execution.kernel import tool_gates
from src.services.flow_builder.flow_runner_service import FlowRunnerService

out_path, break_gate = sys.argv[1], sys.argv[2] == "break"
execution_id, flow_config, inputs, group_context = pickle.loads(
    base64.b64decode(sys.stdin.read())
)
ran = []

async def body(self, execution_id, job_id, config):
    ran.append(execution_id)
    return {"success": True, "result": {"content": "answer"}, "execution_id": execution_id}

def broken(*args, **kwargs):
    raise ImportError("hitl notify could not be imported")

gate = broken if break_gate else tool_gates.install_tool_approval_hook
with patch.object(FlowRunnerService, "_run_dynamic_flow", body), patch.object(
    tool_gates, "install_tool_approval_hook", gate
):
    result = entry.run_flow_in_process(execution_id, flow_config, inputs, group_context)

with open(out_path, "w") as fh:
    json.dump({"status": result.get("status"), "error": result.get("error"), "ran": ran}, fh)
os._exit(0)  # as the real wrapper does: tracing threads must not hold exit
"""


def _payload():
    context = GroupContext(group_ids=[WS], group_email="a@example.com")
    flow_config = {
        "flow_id": None,
        "run_name": "Flow run",
        "nodes": [{"id": "n1", "type": "crewNode", "data": {"label": "c"}}],
        "edges": [],
        "flow_config": {},
        "inputs": {},
        "model": None,
        "group_context": context,
        "group_id": WS,
        "execution_id": JOB_ID,
    }
    args = (JOB_ID, flow_config, {}, context)
    return base64.b64encode(pickle.dumps(args)).decode()


def _database(path):
    engine = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(
            ExecutionHistory(
                job_id=JOB_ID,
                status="RUNNING",
                group_id=WS,
                execution_type="flow",
                created_at=datetime(2026, 12, 25, 12, 0, 0),
                inputs={"nodes": [{"id": "n1"}], "execution_type": "flow"},
            )
        )
        session.commit()
    engine.dispose()


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    """The child with its gate broken and, as the control, intact; side by side."""
    launched = {}
    for mode in ("break", "keep"):
        workdir = tmp_path_factory.mktemp(mode)
        _database(workdir / "app.db")
        out = workdir / "child.json"
        env = {
            "PATH": "/usr/bin:/bin",
            "HOME": str(workdir),
            "DATABASE_TYPE": "sqlite",
            "SQLITE_DB_PATH": str(workdir / "app.db"),
            "LOG_DIR": str(workdir / "logs"),
            "PYTHONPATH": str(BACKEND),
        }
        process = subprocess.Popen(
            [sys.executable, "-c", CHILD, str(out), mode],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=BACKEND,
            env=env,
        )
        launched[mode] = (process, out)
    seen = {}
    for mode, (process, out) in launched.items():
        try:
            _, stderr = process.communicate(input=_payload(), timeout=240)
        except subprocess.TimeoutExpired:
            process.kill()  # never leave the spawned interpreter running
            process.communicate()
            raise
        assert out.exists(), (process.returncode, stderr[-3000:])
        seen[mode] = json.loads(out.read_text())
    return seen


class TestTheFlowSubprocess:
    def test_a_run_whose_approval_gate_cannot_be_installed_fails(self, runs):
        assert runs["break"]["status"] == "FAILED"
        assert "hitl notify could not be imported" in runs["break"]["error"]

    def test_its_flow_never_starts(self, runs):
        assert runs["break"]["ran"] == []

    def test_with_the_gate_installed_the_same_run_completes(self, runs):
        assert len(runs["keep"]["ran"]) == 1  # the body is handed the row id
        assert runs["keep"]["status"] == "COMPLETED"
