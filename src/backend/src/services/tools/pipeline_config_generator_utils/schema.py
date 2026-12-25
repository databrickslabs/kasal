"""Input schema of the Pipeline Config Generator tool: drives its Kasal UI form.

Split out of ``pipeline_config_generator_tool``, which re-exports it.
"""

from typing import Optional

from pydantic import BaseModel, Field


class PipelineConfigGeneratorSchema(BaseModel):
    """Input schema — drives the Kasal UI form."""

    # ── PBI Configuration ──
    workspace_id: Optional[str] = Field(None, description="[PBI] Workspace ID (GUID)")
    dataset_id: Optional[str] = Field(
        None, description="[PBI] Dataset / Semantic Model ID (GUID)"
    )
    report_id: Optional[str] = Field(
        None, description="[PBI] Optional Report ID (GUID) for visual metadata"
    )

    # ── Non-Admin credentials (Execute Queries API — data / mapping extraction) ──
    # Provide EITHER a Service Principal (client_id + client_secret) OR a
    # Service Account (client_id + username + password). SA is used when
    # username + password are supplied.
    tenant_id: Optional[str] = Field(
        None, description="[Auth] Azure AD Tenant ID (shared by all credentials)"
    )
    client_id: Optional[str] = Field(
        None,
        description="[Auth - Non-Admin] Client ID (SP or SA app; workspace member, SemanticModel.ReadWrite.All)",
    )
    client_secret: Optional[str] = Field(
        None,
        description="[Auth - Non-Admin SP] Client Secret (Service Principal). Optional for a Service Account.",
    )
    username: Optional[str] = Field(
        None,
        description="[Auth - Non-Admin SA] Service Account username/UPN (enables password grant)",
    )
    password: Optional[str] = Field(
        None, description="[Auth - Non-Admin SA] Service Account password"
    )
    access_token: Optional[str] = Field(
        None,
        description="[Auth - Non-Admin] Pre-obtained OAuth access token (bypasses SP/SA for the data path)",
    )
    auth_method: Optional[str] = Field(
        None,
        description="[Auth] Optional explicit method: 'service_principal' or 'service_account'. Auto-detected from the fields provided when unset (SP-first, matching the shared AadService).",
    )

    # ── Admin credentials (Admin Scanner API) ──
    # Also accepts SP (admin_client_id + admin_client_secret) or SA
    # (admin_client_id + admin_username + admin_password).
    admin_client_id: Optional[str] = Field(
        None,
        description="[Auth - Admin] Client ID (SP or SA app; Tenant.Read.All / Power BI Admin)",
    )
    admin_client_secret: Optional[str] = Field(
        None,
        description="[Auth - Admin SP] Client Secret (Service Principal). Optional for a Service Account.",
    )
    admin_username: Optional[str] = Field(
        None,
        description="[Auth - Admin SA] Service Account username/UPN (enables password grant)",
    )
    admin_password: Optional[str] = Field(
        None, description="[Auth - Admin SA] Service Account password"
    )

    # ── Target UC Namespace ──
    catalog: Optional[str] = Field(
        None, description="[Target] Unity Catalog name (default: main)"
    )
    schema_name: Optional[str] = Field(
        None, description="[Target] UC Schema name (default: default)"
    )

    # ── Optional warehouse + LLM enrichment ──
    warehouse_id: Optional[str] = Field(
        None,
        description="[Enrichment, optional] Databricks SQL warehouse id (or SQL "
        "endpoint URL). When set, config-gen runs SELECT DISTINCT to resolve "
        "flag-column filter_sets and (for cross-fact merges) one LLM call to draft "
        "fact_join_map. Slower and consumes tokens. Omit to keep the fast, "
        "deterministic, LLM-free default.",
    )
    databricks_host: Optional[str] = Field(
        None,
        description="[Enrichment, optional] Workspace host override for the "
        "warehouse queries (defaults to the authenticated workspace).",
    )
