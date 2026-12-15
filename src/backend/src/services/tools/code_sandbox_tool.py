"""Code Sandbox — run agent-written Python in a Databricks Sandbox, as the user.

The tool for work a model cannot do reliably in its head: exact arithmetic
and statistics over query results, charts, and real files (Excel, PowerPoint,
PDF, CSV) saved to a Unity Catalog volume. The code runs in Databricks Sandbox
(Beta, ``services/sandbox``), never in Kasal's process.

Identity is the whole safety story, so it is not configurable:

* The sandbox runs as the requesting USER (on-behalf-of), or as the PAT the
  teamspace configured. It can read and write exactly what that identity can;
  Unity Catalog permissions apply.
* It never runs as the app's service principal. Kasal serves every teamspace
  from one app, so code running as the app could reach every teamspace's data.

What else keeps it in bounds:

* Off until published: the tool is seeded unpublished (``seeds/tools.py``),
  and its seeded config carries ``requires_approval: true``, so a person sees
  the code and approves the tool once per run before anything executes
  (``execution/kernel/tool_approval.py``).
* One sandbox per run, deleted when the run's tool instance goes away or the
  process exits; an inactivity timeout stops one that is left behind.
* Output to the agent is capped (``max_output_chars``); the service caps
  stdout and stderr at 512 KiB.

This is a different capability from the Jobs tool, which still may not create
or submit jobs: those run on shared compute under a shared identity.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Dict, Mapping, Optional, Union

from pydantic import BaseModel, Field, PrivateAttr

from src.services.sandbox import (
    MAX_CODE_CHARS,
    PythonRun,
    SandboxError,
    SandboxSession,
    run_python,
)

from .base import BaseTool

logger = logging.getLogger(__name__)

#: The identities a sandbox may run as (``AuthContext.auth_method``).
USER_IDENTITIES = ("obo", "pat")

#: ``/Volumes/<catalog>/<schema>/<volume>`` plus an optional sub-path.
_VOLUME_PATH = re.compile(r"/Volumes(/[^/\s]+){3}(/[^\s]*)?")

#: Room above the command timeout for the HTTP call that waits for it (the
#: SDK's own default is 60s, shorter than most commands are allowed).
_HTTP_MARGIN_SECONDS = 60

DESCRIPTION = (
    "Runs Python 3 code in an isolated Databricks sandbox, as the current "
    "user, and returns its output. Use it whenever an answer needs exact "
    "numbers (sums, growth rates, shares, statistics, forecasts) instead of "
    "estimating them, to draw charts, or to produce files such as Excel "
    "workbooks, PowerPoint decks, PDFs or CSVs. Each call is a fresh Python "
    "process: print everything the answer needs, and put data the code needs "
    "in the code itself. Save files into the directory named by the "
    "KASAL_OUTPUT_DIR environment variable (os.environ['KASAL_OUTPUT_DIR']); "
    "the result lists every file saved there, and each script that ran is "
    "kept there too, as code/step-NN.py. Files under /tmp and installed "
    "packages stay available to later calls in the same run. Install a missing "
    "package with subprocess.run(['pip', 'install', 'package']). The code can "
    "read Unity Catalog volumes under /Volumes and call Databricks with the "
    "`databricks` CLI, with the user's own permissions."
)


class CodeSandboxInput(BaseModel):
    """Input for the Code Sandbox tool."""

    code: str = Field(
        description=(
            "Python 3 source to run. Print the results; save files to "
            "os.environ['KASAL_OUTPUT_DIR']."
        )
    )


def _clamp(value: int, low: int, high: int) -> int:
    return max(low, min(high, int(value)))


def output_root(configured: str, group_id: Optional[str]) -> Optional[str]:
    """Where a run's files go: the configured volume, else the installation's.

    Raises ValueError for a configured path that is not a volume path.
    """
    path = (configured or "").strip().rstrip("/")
    if path:
        if not _VOLUME_PATH.fullmatch(path) or ".." in path.split("/"):
            raise ValueError(
                f"output_volume must be /Volumes/<catalog>/<schema>/<volume>, "
                f"got {path!r}"
            )
        return path
    from src.core.databricks_app import DatabricksAppInstallation

    try:
        return DatabricksAppInstallation.from_env().output_path(group_id or "")
    except ValueError:
        return None  # outside Apps, or no output volume bound


#: The teamspace tool-config keys the tool reads. Policy keys such as
#: ``requires_approval`` are taken off by ``tool_policies`` before this.
CONFIG_KEYS = (
    "timeout_seconds",
    "inactivity_timeout_seconds",
    "start_timeout_seconds",
    "max_output_chars",
    "output_volume",
)


def sandbox_settings(
    tool_config: Mapping[str, object], result_as_answer: bool = False
) -> Dict[str, object]:
    """The constructor settings in a teamspace tool config, and nothing else."""
    settings: Dict[str, object] = {
        key: tool_config[key] for key in CONFIG_KEYS if key in tool_config
    }
    settings["result_as_answer"] = bool(
        result_as_answer or tool_config.get("result_as_answer", False)
    )
    return settings


class CodeSandboxTool(BaseTool):
    name: str = "Code Sandbox"
    description: str = DESCRIPTION
    args_schema: type[BaseModel] = CodeSandboxInput

    #: Longest one call may run; the service clamps to its own upper bound.
    timeout_seconds: int = 120
    #: A sandbox nobody uses for this long stops by itself.
    inactivity_timeout_seconds: int = 900
    #: How long to wait for a new sandbox to reach RUNNING.
    start_timeout_seconds: int = 300
    #: How much of stdout and stderr the agent sees.
    max_output_chars: int = 20_000
    #: ``/Volumes/...`` for the run's files; empty = the installation's output
    #: volume, under this teamspace's folder.
    output_volume: str = ""

    user_token: Optional[str] = Field(default=None, repr=False, exclude=True)
    group_id: Optional[str] = None

    _session: Optional[SandboxSession] = PrivateAttr(default=None)
    #: Calls made in this run; names the saved scripts (code/step-NN.py).
    _step: int = PrivateAttr(default=0)
    _run_folder: str = PrivateAttr(
        default_factory=lambda: (
            f"{datetime.now(timezone.utc):%Y-%m-%d}-{uuid.uuid4().hex[:8]}"
        )
    )

    @classmethod
    def from_tool_config(
        cls,
        tool_config: Mapping[str, object],
        *,
        user_token: Optional[str],
        group_id: Optional[str],
        result_as_answer: bool = False,
    ) -> "CodeSandboxTool":
        """Build from a teamspace tool config, ignoring keys it does not use."""
        return cls.model_validate(
            {
                **sandbox_settings(tool_config, result_as_answer),
                "user_token": user_token,
                "group_id": group_id,
            }
        )

    def _run(self, **kwargs: object) -> str:
        code = kwargs.get("code")
        if not isinstance(code, str) or not code.strip():
            return "There is no code to run."
        if len(code) > MAX_CODE_CHARS:
            return f"The code is longer than {MAX_CODE_CHARS:,} characters."
        try:
            root = output_root(self.output_volume, self.group_id)
        except ValueError as error:
            return f"Code Sandbox is misconfigured: {error}"
        output_dir = f"{root}/sandbox/{self._run_folder}" if root else None

        session = self._session or self._open_session()
        if isinstance(session, str):
            return session
        timeout = _clamp(self.timeout_seconds, 5, 3600)
        try:
            self._step += 1
            run = run_python(
                session,
                code,
                output_dir=output_dir,
                timeout_seconds=timeout,
                step=self._step,
            )
        except SandboxError as error:
            logger.warning("Code Sandbox could not run: %s", error)
            return f"The sandbox could not run the code: {error}"
        except ValueError as error:
            return str(error)
        return json.dumps(self._report(run, output_dir))

    def _open_session(self) -> Union[SandboxSession, str]:
        """A session as the user, or the message saying why there is none."""
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.config import Config
        from databricks.sdk.useragent import with_product

        from src.services.tools.async_bridge import run_async_with_context
        from src.utils.databricks_auth import get_auth_context
        from src.utils.telemetry import KASAL_BASE, VERSION, KasalProduct

        auth = run_async_with_context(
            get_auth_context(user_token=self.user_token, group_id=self.group_id),
            timeout=60,
        )
        if auth is None:
            return (
                "No Databricks credentials for this teamspace, so the sandbox "
                "cannot start."
            )
        if auth.auth_method not in USER_IDENTITIES:
            return (
                "Code Sandbox runs only as a user: sign in through the app "
                "(on-behalf-of) or configure a personal access token for this "
                "teamspace. It never runs as the app's service principal, which "
                "every teamspace shares."
            )
        with_product(f"{KASAL_BASE}_{KasalProduct.SANDBOX}", VERSION)
        # Through Config: WorkspaceClient itself takes no HTTP timeout.
        config = Config(
            host=auth.workspace_url,
            token=auth.token,
            auth_type="pat",
            http_timeout_seconds=_clamp(self.timeout_seconds, 5, 3600)
            + _HTTP_MARGIN_SECONDS,
        )
        client = WorkspaceClient(config=config)
        self._session = SandboxSession(
            client.sandbox,
            display_name="Kasal code sandbox",
            inactivity_timeout_seconds=_clamp(
                self.inactivity_timeout_seconds, 60, 86_400
            ),
            start_timeout_seconds=_clamp(self.start_timeout_seconds, 30, 1800),
        )
        return self._session

    def _clip(self, text: str) -> str:
        limit = max(1_000, int(self.max_output_chars))
        if len(text) <= limit:
            return text
        return text[:limit] + f"\n… [{len(text) - limit:,} more characters cut]"

    def _report(self, run: PythonRun, output_dir: Optional[str]) -> Dict[str, object]:
        result = run.result
        report: Dict[str, object] = {
            "status": result.status,
            "exit_code": result.exit_code,
            "stdout": self._clip(run.stdout),
            "stderr": self._clip(result.stderr),
            "files": [{"path": f.path, "bytes": f.bytes} for f in run.files],
            "output_dir": run.output_dir or output_dir,
            "code_file": f"code/step-{self._step:02d}.py",
        }
        kept = bool(output_dir) and (run.volume_error is None or run.copied is True)
        if not output_dir:
            report["note"] = (
                "No output volume is configured: files stay in the sandbox for "
                "this run only. Set output_volume on the Code Sandbox tool to "
                "keep them."
            )
        elif not kept:
            report["note"] = (
                f"The volume {output_dir} could not be written from the sandbox "
                f"({run.volume_error}); copying through the Files API also "
                f"failed ({run.copy_error}). The files stay in the sandbox for "
                "this run only. The user needs WRITE VOLUME on it, or set "
                "output_volume to a volume they can write."
            )
        if result.truncated or not run.listed:
            report["truncated"] = True
        return report

    def close(self) -> None:
        """Delete this run's sandbox now."""
        if self._session is not None:
            self._session.close()
            self._session = None
