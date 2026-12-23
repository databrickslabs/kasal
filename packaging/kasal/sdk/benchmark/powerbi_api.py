"""The Power BI and Fabric REST calls a benchmark model needs, with a service principal.

Four calls: create a semantic model from a definition (Fabric, long-running),
refresh it (Power BI), run a DAX query (``executeQueries``) and delete it
(Fabric). The service principal signs in with the client-credentials grant.

The transport is a function ``(method, url, headers, body) -> (status, headers,
body)``, so the tests answer every call with a fake. The token is never put in
an error message.
"""

from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Mapping

__all__ = ["ApiError", "PowerBiApi", "urllib_transport"]

Transport = Callable[
    [str, str, Mapping[str, str], bytes | None], tuple[int, dict[str, str], bytes]
]

FABRIC_API = "https://api.fabric.microsoft.com/v1"
POWERBI_API = "https://api.powerbi.com/v1.0/myorg"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
POWERBI_SCOPE = "https://analysis.windows.net/powerbi/api/.default"
_MAX_ATTEMPTS = 5
_POLL_SECONDS = 5.0
_POLL_LIMIT = 120
_REFRESH_DONE = {"Completed", "Failed", "Cancelled", "Disabled"}


class ApiError(RuntimeError):
    """A call did not succeed. The message names the call and the service's reason."""


def urllib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> tuple[int, dict[str, str], bytes]:
    """The real transport: one HTTPS request, the status and headers, the body."""
    if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
        raise ValueError(f"refusing {method} to a non-HTTP(S) URL")
    request = urllib.request.Request(
        url, data=body, method=method, headers=dict(headers)
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers or {}), error.read()


class PowerBiApi:
    """Power BI and Fabric calls for one service principal.

    Args:
        tenant_id: The Microsoft Entra tenant id.
        client_id: The service principal's application id.
        client_secret: Its client secret.
        transport: The HTTP function; the real one when None.
        sleep: How the poll loops wait; a fake in tests.
    """

    def __init__(
        self,
        *,
        tenant_id: str,
        client_id: str,
        client_secret: str,
        transport: Transport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._tenant_id = tenant_id
        self._client_id = client_id
        self._client_secret = client_secret
        self._transport = transport or urllib_transport
        self._sleep = sleep
        self._tokens: dict[str, str] = {}

    # --- plumbing ----------------------------------------------------------------

    def _token(self, scope: str) -> str:
        if scope not in self._tokens:
            url = (
                f"https://login.microsoftonline.com/{self._tenant_id}/oauth2/v2.0/token"
            )
            body = urllib.parse.urlencode(
                {
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                    "scope": scope,
                }
            ).encode("utf-8")
            status, _, raw = self._send(
                "POST",
                url,
                {"Content-Type": "application/x-www-form-urlencoded"},
                body,
                "sign-in",
            )
            if status != 200:
                raise ApiError(f"sign-in failed with HTTP {status}: {_reason(raw)}")
            self._tokens[scope] = str(json.loads(raw)["access_token"])
        return self._tokens[scope]

    def _send(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None,
        what: str,
    ) -> tuple[int, dict[str, str], bytes]:
        """One call, retried on 429 and 5xx with the service's Retry-After when it gives one."""
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            status, response_headers, raw = self._transport(method, url, headers, body)
            retryable = status == 429 or 500 <= status < 600
            if not retryable or attempt == _MAX_ATTEMPTS:
                return status, _lower(response_headers), raw
            self._sleep(_retry_after(_lower(response_headers), attempt))
        raise ApiError(f"{what}: no answer")  # pragma: no cover - the loop returns

    def _call(
        self,
        method: str,
        url: str,
        scope: str,
        payload: Any = None,
        what: str = "",
        expected: tuple[int, ...] = (200,),
    ) -> tuple[int, dict[str, str], Any]:
        headers = {"Authorization": f"Bearer {self._token(scope)}"}
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode("utf-8")
        status, response_headers, raw = self._send(method, url, headers, body, what)
        if status not in expected:
            raise ApiError(f"{what} failed with HTTP {status}: {_reason(raw)}")
        data = json.loads(raw) if raw.strip() else None
        return status, response_headers, data

    # --- the four calls ----------------------------------------------------------

    def create_model(
        self, workspace_id: str, display_name: str, parts: list[dict[str, str]]
    ) -> str:
        """Create a semantic model from its definition parts; returns its id.

        Waits for the long-running operation when the service answers 202.
        """
        return self._create_item(
            "semanticModels",
            workspace_id,
            display_name,
            parts,
            "create the semantic model",
        )

    def create_report(
        self, workspace_id: str, display_name: str, parts: list[dict[str, str]]
    ) -> str:
        """Create a report from its PBIR definition parts; returns its id."""
        return self._create_item(
            "reports", workspace_id, display_name, parts, "create the report"
        )

    def _create_item(
        self,
        kind: str,
        workspace_id: str,
        display_name: str,
        parts: list[dict[str, str]],
        what: str,
    ) -> str:
        """Create a Fabric item of one kind from its definition; waits for a 202 operation."""
        url = f"{FABRIC_API}/workspaces/{workspace_id}/{kind}"
        payload = {
            "displayName": display_name,
            "definition": {"parts": parts},
        }
        status, headers, data = self._call(
            "POST", url, FABRIC_SCOPE, payload, what, (200, 201, 202)
        )
        if status in (200, 201):
            return str(data["id"])
        operation = headers.get("location")
        if not operation:
            raise ApiError(f"{what}: 202 without a Location header")
        return self._operation_result(operation, what)

    def _operation_result(self, operation_url: str, what: str) -> str:
        for _ in range(_POLL_LIMIT):
            _, _, state = self._call(
                "GET", operation_url, FABRIC_SCOPE, what="poll the operation"
            )
            status = str((state or {}).get("status", ""))
            if status == "Succeeded":
                _, _, result = self._call(
                    "GET",
                    operation_url.rstrip("/") + "/result",
                    FABRIC_SCOPE,
                    what="read the result",
                )
                return str(result["id"])
            if status in ("Failed", "Undefined"):
                raise ApiError(
                    f"{what} ended as {status}: {_reason(json.dumps(state).encode())}"
                )
            self._sleep(_POLL_SECONDS)
        raise ApiError(f"{what} did not finish in time")

    def workspace_id(self, display_name: str) -> str | None:
        """The id of the workspace with that name the principal can see, or None."""
        return self._named(f"{FABRIC_API}/workspaces", display_name, "workspace")

    def create_workspace(self, display_name: str, capacity_id: str) -> str:
        """Create a workspace on a capacity; returns its id. Nothing else is set."""
        _, _, data = self._call(
            "POST",
            f"{FABRIC_API}/workspaces",
            FABRIC_SCOPE,
            {"displayName": display_name, "capacityId": capacity_id},
            "create the workspace",
            (200, 201),
        )
        return str(data["id"])

    def capacity_id(self, display_name: str) -> str | None:
        """The id of the capacity with that display name the principal can see, or None."""
        return self._named(f"{FABRIC_API}/capacities", display_name, "capacity")

    def report_id(self, workspace_id: str, display_name: str) -> str | None:
        """The id of the report with that name in the workspace, or None."""
        return self._named(
            f"{FABRIC_API}/workspaces/{workspace_id}/reports", display_name, "report"
        )

    def _named(self, url: str, display_name: str, label: str) -> str | None:
        """The id of the one item of that display name listed at ``url``, or None.

        Follows the service's continuation token. Two items of one name are refused.
        """
        rows: list[dict[str, Any]] = []
        current = url
        while True:
            _, _, data = self._call(
                "GET", current, FABRIC_SCOPE, what=f"list the {label}s"
            )
            page = data or {}
            rows.extend(page.get("value", []))
            token = page.get("continuationToken")
            if not token:
                break
            current = f"{url}?continuationToken={urllib.parse.quote(str(token))}"
        matches = [str(r["id"]) for r in rows if r.get("displayName") == display_name]
        if len(matches) > 1:
            raise ApiError(f"{len(matches)} {label}s are named {display_name!r}")
        return matches[0] if matches else None

    def dataset_id(self, workspace_id: str, display_name: str) -> str | None:
        """The id of the semantic model with that name in the workspace, or None."""
        _, _, data = self._call(
            "GET",
            f"{POWERBI_API}/groups/{workspace_id}/datasets",
            POWERBI_SCOPE,
            what="list the models",
        )
        matches = [
            d["id"]
            for d in (data or {}).get("value", [])
            if d.get("name") == display_name
        ]
        if len(matches) > 1:
            raise ApiError(f"{len(matches)} semantic models are named {display_name!r}")
        return str(matches[0]) if matches else None

    def refresh(self, workspace_id: str, dataset_id: str) -> str:
        """Refresh the model and wait for the refresh to end; returns its status.

        Raises:
            ApiError: the refresh failed and the service gave its reason.
        """
        base = f"{POWERBI_API}/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
        self._call(
            "POST",
            base,
            POWERBI_SCOPE,
            {"notifyOption": "NoNotification"},
            "start the refresh",
            (200, 202),
        )
        for _ in range(_POLL_LIMIT):
            _, _, data = self._call(
                "GET", f"{base}?$top=1", POWERBI_SCOPE, what="read the refresh"
            )
            rows = (data or {}).get("value", [])
            status = str(rows[0].get("status", "Unknown")) if rows else "Unknown"
            if status == "Failed" and rows[0].get("serviceExceptionJson"):
                raise ApiError(
                    "the refresh ended as Failed: "
                    + _refresh_reason(rows[0]["serviceExceptionJson"])
                )
            if status in _REFRESH_DONE:
                return status
            self._sleep(_POLL_SECONDS)
        raise ApiError("the refresh did not finish in time")

    def execute(
        self, workspace_id: str, dataset_id: str, dax: str
    ) -> list[dict[str, Any]]:
        """Run one DAX query; returns its first table's rows."""
        url = (
            f"{POWERBI_API}/groups/{workspace_id}/datasets/{dataset_id}/executeQueries"
        )
        payload = {
            "queries": [{"query": dax}],
            "serializerSettings": {"includeNulls": True},
        }
        _, _, data = self._call(
            "POST", url, POWERBI_SCOPE, payload, "run the DAX query"
        )
        results = (data or {}).get("results", [])
        if not results or results[0].get("error"):
            raise ApiError("the DAX query was refused")
        tables = results[0].get("tables", [])
        return list(tables[0].get("rows", [])) if tables else []

    def delete_model(self, workspace_id: str, model_id: str) -> None:
        """Delete one semantic model by id."""
        url = f"{FABRIC_API}/workspaces/{workspace_id}/semanticModels/{model_id}"
        self._call(
            "DELETE",
            url,
            FABRIC_SCOPE,
            what="delete the semantic model",
            expected=(200, 204),
        )


def _lower(headers: Mapping[str, str]) -> dict[str, str]:
    return {str(k).lower(): str(v) for k, v in headers.items()}


def _retry_after(headers: Mapping[str, str], attempt: int) -> float:
    try:
        return float(headers.get("retry-after", ""))
    except ValueError:
        return float(2**attempt)


def _refresh_reason(service_exception: object) -> str:
    """The service's reason for a failed refresh: its code and its description."""
    text = str(service_exception)
    try:
        data = json.loads(text)
    except ValueError:
        data = None
    if isinstance(data, dict):
        text = " ".join(
            str(data[key]) for key in ("errorCode", "errorDescription") if data.get(key)
        )
    return re.sub(r"</?oii>", "", text)[:400]


def _reason(raw: bytes) -> str:
    """The service's message, short, without anything that is not the service's."""
    text = raw.decode("utf-8", errors="replace").strip()
    try:
        data = json.loads(text)
    except ValueError:
        return text[:300]
    if isinstance(data, dict):
        error_field = data.get("error")
        nested: dict[str, Any] = error_field if isinstance(error_field, dict) else {}
        code = data.get("errorCode") or nested.get("errorCode") or nested.get("code")
        message = (
            data.get("message")
            or nested.get("message")
            or data.get("error_description")
        )
        if not code and isinstance(error_field, str):
            code = error_field
        details = [
            str(item.get("message", ""))
            for item in data.get("moreDetails", []) or []
            if isinstance(item, dict)
        ]
        text = " ".join(
            part for part in [str(code or ""), str(message or "")] + details if part
        )
        return text[:300] or text_of_keys(data)
    return text[:300]


def text_of_keys(data: dict[str, Any]) -> str:
    """When the reply has no known message: its keys only, never its values."""
    return "reply keys: " + ", ".join(sorted(str(k) for k in data))[:200]
