"""PipelineConfigGeneratorTool authentication: the AAD token, the admin scanner and service-principal fallbacks."""

import base64
import json
from unittest.mock import patch

from src.services.powerbi.fabric_definition import ModelDefinition
from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorTool,
)
from src.services.tools.pipeline_config_generator_utils.credentials import PbiCredential

from .support import (
    CLIENT_ID,
    CLIENT_SECRET,
    NO_TMDL,
    SA_PASSWORD,
    SA_USERNAME,
    TENANT_ID,
    make_sa_kwargs,
)


class TestResolveTokenUsesAadService:
    """_resolve_token routes through the shared AadService (same as fetcher/UCMV)."""

    @staticmethod
    def _resolve(tool, **credential):
        """The non-admin token for a credential set; fields not given stay None."""
        unset = {"tenant_id": None, "client_id": None, "client_secret": None}
        credential_set = PbiCredential(**{**unset, **credential})
        return tool._resolve_token(credential=credential_set, label="non-admin")

    def test_service_principal_autodetect(self):
        tool = PipelineConfigGeneratorTool()
        with patch(
            "src.services.converters.formats.powerbi.authentication.AadService"
        ) as MockAad:
            inst = MockAad.return_value
            inst.get_access_token.return_value = "sp-token"
            inst._determine_auth_method.return_value = "service_principal"
            tok = self._resolve(
                tool,
                tenant_id=TENANT_ID,
                client_id=CLIENT_ID,
                client_secret=CLIENT_SECRET,
            )
        assert tok == "sp-token"
        # AadService constructed with the credentials we passed
        _, kw = MockAad.call_args
        assert kw["client_id"] == CLIENT_ID
        assert kw["client_secret"] == CLIENT_SECRET
        assert kw["tenant_id"] == TENANT_ID

    def test_service_account_passthrough(self):
        tool = PipelineConfigGeneratorTool()
        with patch(
            "src.services.converters.formats.powerbi.authentication.AadService"
        ) as MockAad:
            inst = MockAad.return_value
            inst.get_access_token.return_value = "sa-token"
            inst._determine_auth_method.return_value = "service_account"
            tok = self._resolve(
                tool,
                tenant_id=TENANT_ID,
                client_id=CLIENT_ID,
                username=SA_USERNAME,
                password=SA_PASSWORD,
            )
        assert tok == "sa-token"
        _, kw = MockAad.call_args
        assert kw["username"] == SA_USERNAME
        assert kw["password"] == SA_PASSWORD

    def test_explicit_auth_method_forwarded(self):
        tool = PipelineConfigGeneratorTool()
        with patch(
            "src.services.converters.formats.powerbi.authentication.AadService"
        ) as MockAad:
            inst = MockAad.return_value
            inst.get_access_token.return_value = "t"
            inst._determine_auth_method.return_value = "service_account"
            self._resolve(
                tool,
                tenant_id=TENANT_ID,
                client_id=CLIENT_ID,
                username=SA_USERNAME,
                password=SA_PASSWORD,
                auth_method="service_account",
            )
        _, kw = MockAad.call_args
        assert kw["auth_method"] == "service_account"

    def test_access_token_passthrough(self):
        tool = PipelineConfigGeneratorTool()
        with patch(
            "src.services.converters.formats.powerbi.authentication.AadService"
        ) as MockAad:
            inst = MockAad.return_value
            inst.get_access_token.return_value = "oauth-token"
            tok = self._resolve(tool, access_token="oauth-token")
        assert tok == "oauth-token"
        _, kw = MockAad.call_args
        assert kw["access_token"] == "oauth-token"


class TestAdminScannerFallbackTrigger:
    """When the Admin Scanner fails/empties, the tool falls back to Fabric TMDL."""

    def test_tmdl_fallback_runs_when_admin_scan_401(self):
        tool = PipelineConfigGeneratorTool()
        gen = tool._import_generate_config()

        calls = {"fabric": False, "tmdl": False}

        def _boom_scan(*a, **k):
            raise RuntimeError("API 3 (Admin Scan trigger) HTTP 401: ")

        def _fabric(*a, **k):
            calls["fabric"] = True
            return "fab-token"

        def _tmdl(*a, **k):
            calls["tmdl"] = True
            part = {"path": "definition/tables/T.tmdl"}
            part["payload"] = base64.b64encode(b"table T\n\tcolumn c\n").decode()
            return ModelDefinition([part])

        with (
            patch.object(
                PipelineConfigGeneratorTool, "_resolve_token", return_value="tok"
            ),
            patch.object(gen, "extract_relationships", return_value=[]),
            patch.object(gen, "extract_measures", return_value=[]),
            patch.object(gen, "trigger_admin_scan", side_effect=_boom_scan),
            patch.object(gen, "get_fabric_token", side_effect=_fabric),
            patch.object(gen, "fetch_tmdl", side_effect=_tmdl),
        ):
            result = tool._run(**make_sa_kwargs())

        # Fallback path must have been taken, and the run must NOT hard-error with 401
        assert calls["fabric"] is True
        assert calls["tmdl"] is True
        # Intent: the run recovered (produced a config), not that the 401 text is
        # absent — the 401 now legitimately appears in the surfaced warnings[].
        _res = json.loads(result)
        assert "error" not in _res
        assert "proposed_config" in _res


class TestServicePrincipalLastResortFallback:
    """When admin scan 401s AND Fabric TMDL is empty, retry admin scan with SP secret."""

    def test_sp_fallback_runs_when_tmdl_empty_and_secret_present(self):
        tool = PipelineConfigGeneratorTool()
        gen = tool._import_generate_config()

        calls = {"sp_scan": 0, "sa_scan": 0}

        def _scan(token, ws):
            # First call (SA token) 401s; second call (SP token) succeeds.
            if token == "sp-admin-token":
                calls["sp_scan"] += 1
                return {"workspaces": [{"datasets": [{"id": "ds", "tables": []}]}]}
            calls["sa_scan"] += 1
            raise RuntimeError("API 3 (Admin Scan trigger) HTTP 401: ")

        def _resolve(self, **kw):
            # admin-SP-fallback uses the SP secret path
            if kw.get("label") == "admin-SP-fallback":
                return "sp-admin-token"
            return "sa-token"

        # SA kwargs + an admin_client_secret present (so SP fallback is eligible)
        kwargs = dict(make_sa_kwargs())
        kwargs["admin_client_secret"] = "sp-secret"

        with (
            patch.object(PipelineConfigGeneratorTool, "_resolve_token", _resolve),
            patch.object(gen, "extract_relationships", return_value=[]),
            patch.object(gen, "extract_measures", return_value=[]),
            patch.object(gen, "trigger_admin_scan", side_effect=_scan),
            patch.object(
                gen,
                "parse_admin_tables",
                return_value={
                    "T": {"columns": [], "mquery_expression": "", "measures": []}
                },
            ),
            patch.object(gen, "get_fabric_token", return_value="fab"),
            patch.object(gen, "fetch_tmdl", return_value=NO_TMDL),
        ):  # TMDL unavailable
            result = tool._run(**kwargs)

        assert calls["sp_scan"] == 1  # SP fallback actually retried the scanner
        # Intent: recovered (produced a config), not that the 401 text is absent —
        # the 401 now legitimately appears in the surfaced warnings[].
        _res = json.loads(result)
        assert "error" not in _res
        assert "proposed_config" in _res

    def test_no_sp_fallback_without_secret(self):
        """SA-only (no secret) must NOT attempt the SP fallback."""
        tool = PipelineConfigGeneratorTool()
        gen = tool._import_generate_config()
        sp_attempted = {"v": False}

        def _resolve(self, **kw):
            if kw.get("label") == "admin-SP-fallback":
                sp_attempted["v"] = True
            return "sa-token"

        with (
            patch.object(PipelineConfigGeneratorTool, "_resolve_token", _resolve),
            patch.object(gen, "extract_relationships", return_value=[]),
            patch.object(gen, "extract_measures", return_value=[]),
            patch.object(
                gen, "trigger_admin_scan", side_effect=RuntimeError("HTTP 401: ")
            ),
            patch.object(gen, "get_fabric_token", return_value="fab"),
            patch.object(gen, "fetch_tmdl", return_value=NO_TMDL),
        ):
            tool._run(**make_sa_kwargs())  # no admin_client_secret

        assert sp_attempted["v"] is False


class TestMeasureDaxSpFallback:
    """API 2 (measures/DAX) retries with a Service Principal when the SA fails."""

    def test_api2_sp_fallback_recovers_measures(self):
        tool = PipelineConfigGeneratorTool()
        gen = tool._import_generate_config()
        calls = {"measures": 0}

        def _measures(token, ws, ds):
            calls["measures"] += 1
            if token == "sp-data-token":
                return [
                    {"measure_name": "M", "table_name": "T", "expression": "SUM(x)"}
                ]
            raise RuntimeError("XMLA 401 for service account")

        def _resolve(self, **kw):
            return (
                "sp-data-token" if kw.get("label") == "data-SP-fallback" else "sa-token"
            )

        # SA creds + a non-admin client_secret present → SP data fallback eligible
        kwargs = dict(make_sa_kwargs())
        kwargs["client_secret"] = "sp-secret"

        with (
            patch.object(PipelineConfigGeneratorTool, "_resolve_token", _resolve),
            patch.object(gen, "extract_relationships", return_value=[]),
            patch.object(gen, "extract_measures", side_effect=_measures),
            patch.object(gen, "trigger_admin_scan", return_value={"workspaces": []}),
            patch.object(gen, "parse_admin_tables", return_value={}),
            patch.object(gen, "get_fabric_token", return_value="fab"),
            patch.object(gen, "fetch_tmdl", return_value=NO_TMDL),
        ):
            tool._run(**kwargs)

        # extract_measures called twice: SA (fail) then SP (success)
        assert calls["measures"] == 2

    def test_api2_no_sp_fallback_without_secret(self):
        tool = PipelineConfigGeneratorTool()
        gen = tool._import_generate_config()
        calls = {"measures": 0}

        def _measures(token, ws, ds):
            calls["measures"] += 1
            raise RuntimeError("XMLA 401")

        def _resolve(self, **kw):
            return "sa-token"

        with (
            patch.object(PipelineConfigGeneratorTool, "_resolve_token", _resolve),
            patch.object(gen, "extract_relationships", return_value=[]),
            patch.object(gen, "extract_measures", side_effect=_measures),
            patch.object(gen, "trigger_admin_scan", return_value={"workspaces": []}),
            patch.object(gen, "parse_admin_tables", return_value={}),
            patch.object(gen, "get_fabric_token", return_value="fab"),
            patch.object(gen, "fetch_tmdl", return_value=NO_TMDL),
        ):
            tool._run(**make_sa_kwargs())  # no client_secret

        # Only the SA attempt — no SP retry without a secret
        assert calls["measures"] == 1
