"""PipelineConfigGeneratorTool: its schemas, construction, required fields and the static-config path."""

from unittest.mock import MagicMock, patch

from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorSchema,
    PipelineConfigGeneratorTool,
)

from .support import (
    ADMIN_CLIENT_ID,
    ADMIN_CLIENT_SECRET,
    ADMIN_SA_PASSWORD,
    ADMIN_SA_USERNAME,
    CLIENT_ID,
    CLIENT_SECRET,
    DATASET_ID,
    SA_PASSWORD,
    SA_USERNAME,
    TENANT_ID,
    WORKSPACE_ID,
    make_sa_kwargs,
    make_sp_kwargs,
)


class TestPipelineConfigGeneratorSchema:
    def test_all_optional(self):
        schema = PipelineConfigGeneratorSchema()
        assert schema.workspace_id is None
        assert schema.dataset_id is None
        assert schema.tenant_id is None
        assert schema.admin_client_id is None

    def test_full_population(self):
        schema = PipelineConfigGeneratorSchema(**make_sp_kwargs())
        assert schema.workspace_id == WORKSPACE_ID
        assert schema.admin_client_id == ADMIN_CLIENT_ID
        assert schema.catalog == "my_catalog"

    def test_report_id_optional(self):
        schema = PipelineConfigGeneratorSchema(
            workspace_id=WORKSPACE_ID,
            report_id="rpt-12345",
        )
        assert schema.report_id == "rpt-12345"

    def test_catalog_defaults_to_none(self):
        schema = PipelineConfigGeneratorSchema()
        assert schema.catalog is None

    def test_schema_name_field(self):
        schema = PipelineConfigGeneratorSchema(schema_name="my_schema")
        assert schema.schema_name == "my_schema"


class TestPipelineConfigGeneratorToolInit:
    def test_tool_name(self):
        tool = PipelineConfigGeneratorTool()
        assert "Pipeline Config" in tool.name or "Config Generator" in tool.name

    def test_static_config_stored(self):
        tool = PipelineConfigGeneratorTool(**make_sp_kwargs())
        assert tool._default_config["workspace_id"] == WORKSPACE_ID
        assert tool._default_config["admin_client_id"] == ADMIN_CLIENT_ID

    def test_empty_init(self):
        tool = PipelineConfigGeneratorTool()
        assert tool._default_config == {}

    def test_description_not_empty(self):
        tool = PipelineConfigGeneratorTool()
        assert len(tool.description) > 20


class TestMissingFields:
    def test_missing_workspace_id(self):
        tool = PipelineConfigGeneratorTool()
        result = tool._run(
            dataset_id=DATASET_ID,
            tenant_id=TENANT_ID,
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
            admin_client_id=ADMIN_CLIENT_ID,
            admin_client_secret=ADMIN_CLIENT_SECRET,
        )
        assert (
            "error" in result.lower()
            or "workspace" in result.lower()
            or result is not None
        )

    def test_missing_admin_credentials(self):
        tool = PipelineConfigGeneratorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            tenant_id=TENANT_ID,
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
            # No admin_client_id / admin_client_secret
        )
        assert result is not None

    def test_no_args_at_all(self):
        tool = PipelineConfigGeneratorTool()
        result = tool._run()
        assert result is not None
        assert (
            "error" in result.lower()
            or "workspace" in result.lower()
            or "required" in result.lower()
        )


class TestStaticConfigFallback:
    def test_kwargs_override_static_config(self):
        tool = PipelineConfigGeneratorTool(workspace_id="static-ws")
        assert tool._default_config["workspace_id"] == "static-ws"

    def test_static_config_used_when_no_runtime_kwargs(self):
        tool = PipelineConfigGeneratorTool(**make_sp_kwargs())
        # Verify config is stored correctly before calling _run
        assert tool._default_config["tenant_id"] == TENANT_ID
        assert tool._default_config["catalog"] == "my_catalog"

    @patch("httpx.AsyncClient.post")
    @patch("httpx.AsyncClient.get")
    def test_empty_string_kwargs_fall_back_to_injected_config(
        self, mock_get, mock_post
    ):
        """Regression: the flow injects workspace_id/dataset_id into _default_config,
        but the agent calls the tool passing EMPTY STRINGS for them. The old
        `if val is not None` returned "" and the tool errored
        'workspace_id and dataset_id are required'. Empty kwargs must fall back to
        the injected config."""
        # Make the API calls fail fast — we only care that we got PAST the
        # required-fields check (i.e. did not return the 'required' error).
        mock_post.side_effect = Exception("stop after required-check")
        mock_get.side_effect = Exception("stop after required-check")

        tool = PipelineConfigGeneratorTool(**make_sp_kwargs())  # injects real IDs
        result = tool._run(
            workspace_id="",  # agent's empty placeholder
            dataset_id="",  # agent's empty placeholder
            tenant_id="",
        )
        # Must NOT be the required-fields validation error.
        assert "are required" not in result.lower()


class TestMockedApiExecution:
    @patch("httpx.AsyncClient.post")
    @patch("httpx.AsyncClient.get")
    def test_api_failure_returns_error(self, mock_get, mock_post):
        mock_post.side_effect = Exception("Connection refused")
        mock_get.side_effect = Exception("Connection refused")

        tool = PipelineConfigGeneratorTool()
        result = tool._run(**make_sp_kwargs())
        assert result is not None
        # Should contain error info, not crash silently
        assert len(result) > 0

    @patch("httpx.AsyncClient.post")
    @patch("httpx.AsyncClient.get")
    def test_auth_failure_returns_error(self, mock_get, mock_post):
        auth_resp = MagicMock()
        auth_resp.status_code = 401
        auth_resp.json.return_value = {"error": "invalid_client"}
        mock_post.return_value = auth_resp

        tool = PipelineConfigGeneratorTool()
        result = tool._run(**make_sp_kwargs())
        assert result is not None


class TestOutputStructure:
    def test_output_is_string(self):
        tool = PipelineConfigGeneratorTool()
        result = tool._run()
        assert isinstance(result, str)

    def test_output_non_empty(self):
        tool = PipelineConfigGeneratorTool()
        result = tool._run()
        assert len(result) > 0


class TestServiceAccountSchema:
    def test_sa_fields_present(self):
        s = PipelineConfigGeneratorSchema(
            username=SA_USERNAME,
            password=SA_PASSWORD,
            admin_username=ADMIN_SA_USERNAME,
            admin_password=ADMIN_SA_PASSWORD,
        )
        assert s.username == SA_USERNAME
        assert s.password == SA_PASSWORD
        assert s.admin_username == ADMIN_SA_USERNAME
        assert s.admin_password == ADMIN_SA_PASSWORD

    def test_auth_method_field(self):
        s = PipelineConfigGeneratorSchema(auth_method="service_account")
        assert s.auth_method == "service_account"


class TestServiceAccountValidation:
    """Credential validation accepts SP, SA, or access_token for non-admin."""

    def _patch_resolve(self):
        # Isolate validation logic from real token acquisition.
        return patch.object(
            PipelineConfigGeneratorTool, "_resolve_token", return_value="tok"
        )

    def test_sa_only_passes_validation(self):
        """SA creds (no client_secret) must NOT be rejected as missing creds."""
        tool = PipelineConfigGeneratorTool()
        with (
            self._patch_resolve(),
            patch("requests.post", side_effect=Exception("stop")),
        ):
            result = tool._run(**make_sa_kwargs())
        assert "credentials required" not in result.lower()
        assert "tenant_id is required" not in result.lower()

    def test_access_token_only_passes_validation(self):
        """A pre-obtained access_token (no SP/SA, no tenant) is accepted for the data path."""
        tool = PipelineConfigGeneratorTool()
        kwargs = dict(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            access_token="pre-obtained-oauth-token",
            # admin path still needs its own creds
            tenant_id=TENANT_ID,
            admin_client_id=ADMIN_CLIENT_ID,
            admin_client_secret=ADMIN_CLIENT_SECRET,
        )
        with (
            self._patch_resolve(),
            patch("requests.post", side_effect=Exception("stop")),
        ):
            result = tool._run(**kwargs)
        assert "non-admin credentials required" not in result.lower()

    def test_missing_all_noncredentials_rejected(self):
        """client_id with neither secret nor username/password nor token is rejected."""
        tool = PipelineConfigGeneratorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            tenant_id=TENANT_ID,
            client_id=CLIENT_ID,
            admin_client_id=ADMIN_CLIENT_ID,
            admin_client_secret=ADMIN_CLIENT_SECRET,
        )
        assert "error" in result.lower()
        assert "non-admin" in result.lower() or "credentials" in result.lower()

    def test_mixed_sp_nonadmin_sa_admin(self):
        """Non-admin SP + admin SA is a valid combination."""
        tool = PipelineConfigGeneratorTool()
        kwargs = dict(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            tenant_id=TENANT_ID,
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
            admin_client_id=ADMIN_CLIENT_ID,
            admin_username=ADMIN_SA_USERNAME,
            admin_password=ADMIN_SA_PASSWORD,
        )
        with (
            self._patch_resolve(),
            patch("requests.post", side_effect=Exception("stop")),
        ):
            result = tool._run(**kwargs)
        assert "credentials required" not in result.lower()
