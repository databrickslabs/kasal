"""Workspace ids and credentials shared by the PipelineConfigGeneratorTool suites."""

from src.services.powerbi.fabric_definition import ModelDefinition

NO_TMDL = ModelDefinition(None, "HTTP 403")  # a workspace that is not Fabric-enabled
WORKSPACE_ID = "ws-aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb"
DATASET_ID = "ds-cccccccc-4444-5555-6666-dddddddddddd"
TENANT_ID = "tenant-eeeeeeee-7777-8888-9999-ffffffffffff"
CLIENT_ID = "client-11111111-aaaa-bbbb-cccc-222222222222"
CLIENT_SECRET = "non-admin-secret"
ADMIN_CLIENT_ID = "admin-client-33333333-dddd-eeee-ffff-444444444444"
ADMIN_CLIENT_SECRET = "admin-secret"


def make_sp_kwargs(include_admin=True):
    kwargs = dict(
        workspace_id=WORKSPACE_ID,
        dataset_id=DATASET_ID,
        tenant_id=TENANT_ID,
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
        catalog="my_catalog",
        schema_name="metrics",
    )
    if include_admin:
        kwargs.update(
            admin_client_id=ADMIN_CLIENT_ID,
            admin_client_secret=ADMIN_CLIENT_SECRET,
        )
    return kwargs


SA_USERNAME = "svc-account@contoso.com"
SA_PASSWORD = "sa-password"
ADMIN_SA_USERNAME = "admin-svc@contoso.com"
ADMIN_SA_PASSWORD = "admin-sa-password"


def make_sa_kwargs(include_admin=True):
    """Service Account credentials for both paths (no client_secret)."""
    kwargs = dict(
        workspace_id=WORKSPACE_ID,
        dataset_id=DATASET_ID,
        tenant_id=TENANT_ID,
        client_id=CLIENT_ID,
        username=SA_USERNAME,
        password=SA_PASSWORD,
        catalog="my_catalog",
        schema_name="metrics",
    )
    if include_admin:
        kwargs.update(
            admin_client_id=ADMIN_CLIENT_ID,
            admin_username=ADMIN_SA_USERNAME,
            admin_password=ADMIN_SA_PASSWORD,
        )
    return kwargs
