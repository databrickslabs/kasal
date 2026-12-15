"""Fabric ``getDefinition`` calls: the POST, its long-running operation, and the PBIR-Legacy fallback.

Synchronous (``requests``), like ``pipeline_config``; the async callers run it in a worker thread. Every request
goes through the shared throttling retry (``http_retry``). A report that the service cannot convert to PBIR
(``FailedToExportReport``) is read in its legacy shape and converted locally (``legacy_report``).

Loaded by ``pipeline_config`` both as a package module and, for the standalone CLI, by file path: the sibling
imports below mirror ``pipeline_config``'s two branches.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Mapping
from types import ModuleType
from typing import NamedTuple
from urllib.parse import urlparse

import requests

if __package__:
    from . import legacy_report as _legacy_module
    from .http_retry import send_with_throttle_retry as _send_with_retry

    _legacy: ModuleType = _legacy_module
else:
    import importlib.util as _ilu
    from pathlib import Path as _Path

    def _load_sibling(mod_name: str, filename: str) -> ModuleType:
        spec = _ilu.spec_from_file_location(
            mod_name, _Path(__file__).resolve().parent / filename
        )
        if spec is None or spec.loader is None:
            raise ImportError(filename)
        module = _ilu.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    _legacy = _load_sibling("kasal_legacy_report_cli", "legacy_report.py")
    _send_with_retry = _load_sibling(
        "kasal_http_retry_cli", "http_retry.py"
    ).send_with_throttle_retry

logger = logging.getLogger(__name__)

_FABRIC_TRUSTED_SUFFIX = ".fabric.microsoft.com"
_FABRIC_OPERATIONS = "https://api.fabric.microsoft.com/v1/operations/"
_OPERATION_ID = re.compile(r"^[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")
_DEFINITION_URL = re.compile(
    r"https://api\.fabric\.microsoft\.com/v1/workspaces/[A-Za-z0-9-]{1,64}"
    r"/(?:reports|semanticModels)/[A-Za-z0-9-]{1,64}/getDefinition(?:\?format=[A-Za-z]+)?"
)
_OPERATION_POLLS = 60
_POLL_INTERVAL_S = 2
_ERROR_TEXT_CHARS = 400


class FabricDefinitionError(RuntimeError):
    """A getDefinition call, or its long-running operation, did not succeed. The message carries the
    service's error code when it gave one (``Report_Report_FailedToExportReport``)."""


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _error_text(response: requests.Response) -> str:
    try:
        body: object = response.json()
    except ValueError:
        body = response.text
    return str(body)[:_ERROR_TEXT_CHARS]


def _definition_parts(response: requests.Response) -> list[dict[str, object]]:
    data: object = response.json()
    definition = data.get("definition") if isinstance(data, dict) else None
    parts = definition.get("parts") if isinstance(definition, dict) else None
    return (
        [part for part in parts if isinstance(part, dict)]
        if isinstance(parts, list)
        else []
    )


def trusted_location(location: str) -> bool:
    """The operation poll carries the Fabric token, so its Location must be https on a Fabric host with no
    userinfo or port."""
    parsed = urlparse(location)
    host = parsed.hostname or ""
    return (
        parsed.scheme == "https"
        and host.endswith(_FABRIC_TRUSTED_SUFFIX)
        and parsed.netloc.lower() == host
    )


def _operation_id(headers: Mapping[str, str], location: str) -> str:
    """The operation's id: the ``x-ms-operation-id`` header, else the last segment of an
    ``.../operations/<id>`` Location. Only a GUID counts."""
    header = next(
        (value for key, value in headers.items() if key.lower() == "x-ms-operation-id"),
        "",
    )
    path = urlparse(location).path.rstrip("/")
    from_path = path.rsplit("/", 1)[-1] if "/operations/" in path else ""
    for candidate in (str(header or "").strip(), from_path):
        if _OPERATION_ID.match(candidate):
            return candidate
    return ""


def operation_location(headers: Mapping[str, str]) -> str:
    """Where to poll a Fabric 202 operation, or ``""`` when there is nowhere safe.

    The Location is used as is when it is on a Fabric host. In some regions Fabric answers with a
    Power BI cluster host instead (``wabi-….analysis.windows.net``); the token must not go there, so
    the same operation is polled on Fabric's own operations endpoint, by its id.
    """
    location = str(headers.get("Location") or headers.get("location") or "")
    if trusted_location(location):
        return location
    operation_id = _operation_id(headers, location)
    if not operation_id:
        return ""
    logger.info(
        "Fabric operation: Location on %s, polling the Fabric operations endpoint instead",
        urlparse(location).hostname or "no host",
    )
    return _FABRIC_OPERATIONS + operation_id


def follow_operation(
    accepted: requests.Response, headers: dict[str, str], poll_timeout: int, label: str
) -> requests.Response:
    """Poll a Fabric 202 operation to its ``/result`` (a 200 response).

    Raises :class:`FabricDefinitionError` when the Location is not trusted, the operation fails (with the
    service's error code) or it does not finish in time.
    """
    location = operation_location(accepted.headers)
    if not location:
        raise FabricDefinitionError(f"{label}: 202 without a trusted Location")
    for attempt in range(_OPERATION_POLLS):
        time.sleep(_POLL_INTERVAL_S)
        poll = _send_with_retry(
            lambda: requests.get(location, headers=headers, timeout=poll_timeout),  # Location pinned to https Fabric above — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
            f"{label} poll",
        ).json()
        status = poll.get("status")
        if status == "Succeeded":
            logger.info("%s: succeeded after %d poll(s)", label, attempt + 1)
            result = _send_with_retry(
                lambda: requests.get(location + "/result", headers=headers, timeout=60),  # Location pinned to https Fabric above — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
                f"{label} result",
            )
            if result.status_code != 200:
                raise FabricDefinitionError(
                    f"{label} result HTTP {result.status_code}: {_error_text(result)}"
                )
            return result
        if status == "Failed":
            error = poll.get("error") or {}
            code = error.get("errorCode", "") if isinstance(error, dict) else ""
            message = error.get("message", "") if isinstance(error, dict) else ""
            raise FabricDefinitionError(
                f"{label} operation failed: {code}: {message}".rstrip(": ")
            )
    raise FabricDefinitionError(
        f"{label}: did not finish after {_OPERATION_POLLS * _POLL_INTERVAL_S}s"
    )


def post_definition(
    url: str, token: str, label: str, poll_timeout: int = 30
) -> requests.Response:
    """POST a getDefinition call and return its 200 response, following the 202 operation when there is one."""
    if not _DEFINITION_URL.fullmatch(url):
        # The ids in the path come from tool arguments: one with "/", "?" or ".." would send
        # the token's POST to another Fabric endpoint.
        raise ValueError(f"{label}: not a getDefinition URL of one workspace item")
    headers = _headers(token)
    response = _send_with_retry(lambda: requests.post(url, headers=headers, timeout=120), label)  # fixed Fabric host, ids validated by the caller — nosemgrep: tmp.databricks.ssrf.requests-user-url  # fmt: skip
    if response.status_code == 202:
        return follow_operation(response, headers, poll_timeout, label)
    if response.status_code != 200:
        raise FabricDefinitionError(
            f"{label} HTTP {response.status_code}: {_error_text(response)}"
        )
    return response


#: Calls of a semantic model's getDefinition (each with its own throttling retry and operation poll).
MODEL_DEFINITION_ATTEMPTS = 3
_MODEL_RETRY_WAIT_S = 10.0
#: What may succeed when asked again: a throttled or failing service, an operation that failed or
#: did not finish (a second getDefinition of the same model running at the same time, say).
_TRANSIENT_FAILURE = re.compile(
    r"HTTP (?:429|5\d\d)\b|operation failed|did not finish", re.IGNORECASE
)


class ModelDefinition(NamedTuple):
    """A semantic model's TMDL parts, or why there are none.

    ``transient``: the call kept failing in a way that may pass (a degraded read, to be reported
    as such); False with a ``reason`` when the definition is not available to this caller at all
    (the workspace is not Fabric-enabled, no permission, no such model). A NamedTuple, not a
    dataclass: the standalone CLI loads this file by path, outside ``sys.modules``."""

    parts: list[dict[str, object]] | None
    reason: str = ""
    transient: bool = False


def fetch_model_tmdl(token: str, workspace_id: str, dataset_id: str) -> ModelDefinition:
    """The TMDL definition parts of a semantic model, asked up to ``MODEL_DEFINITION_ATTEMPTS``
    times when the failure is transient (``_TRANSIENT_FAILURE``, a dropped connection), with a
    growing wait between. The ids must be validated by the caller (``post_definition`` refuses a
    URL that is not one item's getDefinition)."""
    url = (
        f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}"
        f"/semanticModels/{dataset_id}/getDefinition?format=TMDL"
    )
    label = "TMDL getDefinition"
    reason = ""
    for attempt in range(1, MODEL_DEFINITION_ATTEMPTS + 1):
        try:
            response = post_definition(url, token, label, poll_timeout=60)
            return ModelDefinition(_definition_parts(response))
        except FabricDefinitionError as error:
            reason = str(error)
            if not _TRANSIENT_FAILURE.search(reason):
                return ModelDefinition(None, reason)
        except requests.RequestException as error:
            reason = f"{label}: {type(error).__name__}"
        except ValueError as error:
            # A URL that is not one item's getDefinition, or an answer that is no JSON.
            return ModelDefinition(None, f"{label}: {error}"[:_ERROR_TEXT_CHARS])
        except Exception as error:  # noqa: BLE001 — reported, never raised
            logger.debug("%s failed", label, exc_info=True)
            return ModelDefinition(None, f"{label}: {type(error).__name__}")
        if attempt < MODEL_DEFINITION_ATTEMPTS:
            wait = _MODEL_RETRY_WAIT_S * attempt
            logger.warning(
                "%s: attempt %d of %d failed (%s); trying again in %.0fs",
                label,
                attempt,
                MODEL_DEFINITION_ATTEMPTS,
                reason[:_ERROR_TEXT_CHARS],
                wait,
            )
            time.sleep(wait)
    return ModelDefinition(None, reason, transient=True)


def fetch_report_parts(
    definition_url: str, token: str
) -> tuple[list[dict[str, object]], bool]:
    """Raw PBIR parts (base64 payloads) of a report, and whether the PBIR-Legacy fallback was used.

    ``definition_url`` is the ``.../reports/{id}/getDefinition`` URL without a query. Tries ``format=PBIR``
    first; only a failed conversion (``FailedToExportReport``) falls back to the legacy definition, which is
    converted locally. Any other failure propagates.
    """
    try:
        parts = _definition_parts(
            post_definition(definition_url + "?format=PBIR", token, "Report definition")
        )
        return parts, False
    except FabricDefinitionError as error:
        if not _legacy.is_conversion_failure(str(error)):
            raise
    logger.warning(
        "Report definition: PBIR conversion failed; using the converted legacy definition"
    )
    legacy_parts = _definition_parts(
        post_definition(definition_url, token, "Report definition (legacy)")
    )
    converted: list[dict[str, object]] = _legacy.to_pbir_parts(legacy_parts)
    return converted, True
