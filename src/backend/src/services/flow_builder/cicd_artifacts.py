"""CI/CD artifacts of a finished flow, gathered in the PARENT process.

The flow subprocess returns only the last crew's output as the run's result, so
a flow whose parallel crews each produced a download (Genie Space Generator +
Dashboard Creator) would show one button. After the run, the parent scans the
run's trace outputs for every ``cicd_download_url`` and attaches them all as
``_cicd_all`` for ShowResult to render. Running here, rather than in the child,
means it always runs current code.
"""

import json
from typing import Dict, List, Optional

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().flow

#: The marker every CI/CD artifact output carries.
CICD_URL_KEY = "cicd_download_url"

#: A parsed artifact: its url, type, name and (for Genie) the serialized space.
CicdArtifact = Dict[str, object]


def _decoded(value: object) -> object:
    """``value`` with one layer of JSON-string encoding removed, if it has one."""
    return json.loads(value) if isinstance(value, str) else value


def _unwrapped(parsed: object) -> object:
    """The artifact inside an execution_trace ``{"content": <json>}`` wrapper."""
    if not isinstance(parsed, dict) or "content" not in parsed:
        return parsed
    if CICD_URL_KEY in parsed:
        return parsed
    inner = parsed["content"]
    return inner if isinstance(inner, dict) else _decoded(inner)


def parse_artifact(output: object) -> Optional[CicdArtifact]:
    """The CI/CD artifact one trace output describes, or None.

    A trace output may arrive as a dict, a JSON string, or a JSON string of a
    JSON string, and may be wrapped as ``{"content": "<json>"}``.

    Raises:
        ValueError: the output is not valid JSON.
        TypeError: the output is not text, bytes or a mapping JSON can decode.
    """
    parsed = _unwrapped(_decoded(_decoded(output)))
    if not isinstance(parsed, dict):
        return None
    url = parsed.get(CICD_URL_KEY)
    if not url:
        return None
    artifact: CicdArtifact = {
        CICD_URL_KEY: url,
        "cicd_type": parsed.get("cicd_type", ""),
        "cicd_name": parsed.get("cicd_name", ""),
    }
    if "cicd_serialized_space" in parsed:
        artifact["cicd_serialized_space"] = parsed["cicd_serialized_space"]
    return artifact


def collect_artifacts(outputs: List[object]) -> List[CicdArtifact]:
    """Every distinct artifact in ``outputs``, first occurrence wins."""
    artifacts: List[CicdArtifact] = []
    seen: set[object] = set()
    for output in outputs:
        try:
            artifact = parse_artifact(output)
            # Inside the try: an unhashable url skips this output, not the rest.
            if artifact is None or artifact[CICD_URL_KEY] in seen:
                continue
            seen.add(artifact[CICD_URL_KEY])
        except (ValueError, TypeError) as exc:
            logger.debug("Skipping unparseable CI/CD artifact: %s", exc)
            continue
        artifacts.append(artifact)
    return artifacts


def attach_artifacts(result: object, artifacts: List[CicdArtifact]) -> object:
    """``result`` carrying ``artifacts`` as ``_cicd_all``.

    A dict result gains the key in place. A string result that decodes to an
    object gains it in the re-encoded JSON; any other string is wrapped as
    ``{"_result": <the string>, "_cicd_all": [...]}``. Other results pass through.
    """
    if isinstance(result, dict):
        result["_cicd_all"] = artifacts
        return result
    if not isinstance(result, str):
        return result
    try:
        decoded = json.loads(result)
        decoded["_cicd_all"] = artifacts
        return json.dumps(decoded, indent=2)
    except (ValueError, TypeError):
        return json.dumps({"_result": result, "_cicd_all": artifacts}, indent=2)


async def with_cicd_artifacts(execution_id: str, result: object) -> object:
    """``result`` with every CI/CD artifact the run's traces recorded attached."""
    from src.db.session import routed_scoped_session
    from src.services.trace.service import ExecutionTraceService

    async with routed_scoped_session() as session:
        # Traces are ExecutionTraceService's domain.
        outputs = await ExecutionTraceService(session).outputs_containing(
            execution_id, CICD_URL_KEY
        )
    artifacts = collect_artifacts(outputs)
    if not artifacts:
        logger.info("[CI/CD] No cicd_download_url entries found in executiontrace.")
        return result
    logger.info(
        "[CI/CD] Injected %d artifacts into flow result: %s",
        len(artifacts),
        [a.get("cicd_type") for a in artifacts],
    )
    return attach_artifacts(result, artifacts)
