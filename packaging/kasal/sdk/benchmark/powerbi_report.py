"""Publish a benchmark report: a PBIR folder bound to the published semantic model.

The report folder is in Power BI's public enhanced format (PBIR): ``definition.pbir``
and the ``definition/`` folder (version, report, pages, visuals, bookmarks). The
folder names no workspace and no model: ``definition.pbir`` holds a placeholder
model id, which this module replaces with the id that ``publish-powerbi`` wrote.

Pure apart from reading the folder: no network. The Fabric call is in ``powerbi_api``.
"""

from __future__ import annotations

import base64
import json
import re
from pathlib import Path
from typing import Any, Protocol

from kasal.sdk.benchmark.powerbi_publish import PUBLISH_PREFIX, PublishError

__all__ = ["REQUIRED_PARTS", "publish_report", "read_published", "report_parts"]

#: The report folder's files that every PBIR report needs.
REQUIRED_PARTS = (
    "definition.pbir",
    "definition/version.json",
    "definition/report.json",
    "definition/pages/pages.json",
)
_GUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _json_file(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise PublishError(f"cannot read {path.name}: {error}") from error


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def report_parts(report_dir: Path, dataset_id: str) -> list[dict[str, str]]:
    """The Fabric definition parts of the report folder, bound to ``dataset_id``.

    Every file is ``definition.pbir`` or a JSON file under ``definition/``; anything
    else in the folder is refused, so nothing unreviewed is published.

    Raises:
        PublishError: a bad model id, a missing required file, a file outside the
            format, or a JSON file that does not parse.
    """
    if not _GUID.fullmatch(dataset_id):
        raise PublishError(f"the model id is not a GUID: {dataset_id!r}")
    if not report_dir.is_dir():
        raise PublishError(f"no report folder at {report_dir}")
    pbir = _json_file(report_dir / "definition.pbir")
    if not isinstance(pbir, dict) or "datasetReference" not in pbir:
        raise PublishError("definition.pbir has no datasetReference")
    pbir["datasetReference"] = {
        "byConnection": {"connectionString": f"semanticmodelid={dataset_id}"}
    }
    parts: list[dict[str, str]] = []
    for path in sorted(p for p in report_dir.rglob("*") if p.is_file()):
        relative = path.relative_to(report_dir).as_posix()
        if relative == "definition.pbir":
            text = json.dumps(pbir, ensure_ascii=False)
        elif relative.startswith("definition/") and relative.endswith(".json"):
            text = json.dumps(_json_file(path), ensure_ascii=False)
        else:
            raise PublishError(
                f"the report folder holds a file outside PBIR: {relative}"
            )
        parts.append(
            {"path": relative, "payload": _b64(text), "payloadType": "InlineBase64"}
        )
    present = {part["path"] for part in parts}
    missing = [name for name in REQUIRED_PARTS if name not in present]
    if missing:
        raise PublishError("the report folder lacks " + ", ".join(missing))
    return parts


def read_published(path: Path) -> tuple[str, str]:
    """The workspace id and the semantic model id that ``publish-powerbi`` wrote."""
    data = _json_file(path)
    if (
        not isinstance(data, dict)
        or not data.get("workspace_id")
        or not data.get("dataset_id")
    ):
        raise PublishError(f"{path.name} does not name a workspace_id and a dataset_id")
    return str(data["workspace_id"]), str(data["dataset_id"])


class ReportApi(Protocol):
    """The calls a report publish needs (``PowerBiApi`` provides them)."""

    def report_id(self, workspace_id: str, display_name: str) -> str | None: ...

    def create_report(
        self, workspace_id: str, display_name: str, parts: list[dict[str, str]]
    ) -> str: ...


def publish_report(
    api: ReportApi,
    *,
    workspace_id: str,
    name: str,
    report_dir: Path,
    dataset_id: str,
) -> str:
    """Create the report in the workspace, bound to the model; returns its id.

    Refuses a name outside the benchmark prefix, a report of that name already in
    the workspace, and a folder that is not a valid PBIR report. The report is
    never overwritten.
    """
    if not name.startswith(PUBLISH_PREFIX) or not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise PublishError(
            f"the report name must start with {PUBLISH_PREFIX!r} and use letters, "
            f"digits and underscores only: {name!r}"
        )
    parts = report_parts(report_dir, dataset_id)
    if api.report_id(workspace_id, name) is not None:
        raise PublishError(f"a report named {name!r} is already in the workspace")
    return str(api.create_report(workspace_id, name, parts))
