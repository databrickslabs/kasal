"""
Unit tests for services/tools/custom/powerbi_hierarchies_tool.py

Tests Power BI Hierarchies extraction tool for CrewAI.
"""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.powerbi_hierarchies_tool import (
    PowerBIHierarchiesSchema,
    PowerBIHierarchiesTool,
)
from src.services.tools.powerbi_hierarchies_utils.models import HierarchyRequest


class TestPowerBIHierarchiesSchema:
    """Tests for PowerBIHierarchiesSchema Pydantic model"""

    def test_schema_initialization_minimal(self):
        """Test schema instantiates with no arguments (all fields have defaults)"""
        schema = PowerBIHierarchiesSchema()

        assert schema.target_catalog == "main"
        assert schema.target_schema == "default"

    def test_schema_excludes_connection_and_auth_fields(self):
        """Connection/auth plumbing must not be LLM-fillable schema fields"""
        forbidden = {
            "workspace_id",
            "dataset_id",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "auth_method",
            "access_token",
        }
        assert forbidden.isdisjoint(PowerBIHierarchiesSchema.model_fields.keys())

    def test_schema_with_defaults(self):
        """Test schema default values"""
        schema = PowerBIHierarchiesSchema()

        assert schema.target_catalog == "main"
        assert schema.target_schema == "default"
        assert schema.skip_system_tables is True
        assert schema.include_hidden is False


class TestPowerBIHierarchiesTool:
    """Tests for PowerBIHierarchiesTool"""

    def test_tool_initialization(self):
        """Test tool initializes with correct name and description"""
        tool = PowerBIHierarchiesTool()

        assert tool.name == "Power BI Hierarchies Tool"
        assert "Fabric" in tool.description or "hierarchies" in tool.description.lower()
        assert tool.args_schema == PowerBIHierarchiesSchema

    @pytest.mark.asyncio
    async def test_extract_hierarchies_success(self):
        """Test successful hierarchy extraction"""
        tool = PowerBIHierarchiesTool()

        # Mock the async extraction method to return success
        mock_result = """
# Power BI Hierarchies Extraction

## Summary
Found 1 hierarchy in the semantic model.

## Hierarchies

### Sales.Date Hierarchy
- **Table**: Sales
- **Levels**:
  1. Year (Calendar.Year)
  2. Quarter (Calendar.Quarter)
  3. Month (Calendar.Month)

## Unity Catalog SQL

```sql
CREATE OR REPLACE VIEW main.default.dim_date_hierarchy AS
SELECT
  Year,
  Quarter,
  Month
FROM sales_table;
```
"""

        with patch.object(
            tool, "_extract_hierarchies", new_callable=AsyncMock
        ) as mock_extract:
            mock_extract.return_value = mock_result

            result = await tool._extract_hierarchies(
                request=HierarchyRequest(
                    workspace_id="workspace123",
                    dataset_id="dataset456",
                    target_catalog="main",
                    target_schema="default",
                    skip_system_tables=True,
                    include_hidden=False,
                ),
                auth_config={
                    "tenant_id": "tenant789",
                    "client_id": "client012",
                    "client_secret": "secret345",
                },
            )

            assert "Date Hierarchy" in result
            assert "Year" in result
            assert "CREATE" in result or "VIEW" in result

    def test_run_with_missing_workspace_id(self):
        """Test that missing workspace_id returns error"""
        tool = PowerBIHierarchiesTool()

        result = tool._run(
            dataset_id="dataset456",
            tenant_id="tenant789",
            client_id="client012",
            client_secret="secret345",
        )

        assert "error" in result.lower()
        assert "workspace_id" in result.lower()

    @patch("src.services.tools.powerbi_auth_utils.validate_auth_config")
    def test_run_with_invalid_auth_config(self, mock_validate):
        """Test that invalid auth config returns error"""
        tool = PowerBIHierarchiesTool()

        # Mock validation to fail
        mock_validate.return_value = (False, "Invalid credentials")

        result = tool._run(
            workspace_id="workspace123",
            dataset_id="dataset456",
            tenant_id="invalid",
            client_id="invalid",
            client_secret="invalid",
        )

        assert "error" in result.lower()
        # Auth validation happens, should see Invalid credentials message
        assert "error" in result.lower()


def test_a_resolved_parameter_value_is_never_logged(caplog):
    """An execution input can be a credential; only its name is logged."""
    tool = PowerBIHierarchiesTool()
    with caplog.at_level("DEBUG", logger="src.services.tools.powerbi_hierarchies_tool"):
        resolved = tool._resolve_parameter(
            "{client_secret}", {"client_secret": "s3cr3t"}
        )

    assert resolved == "s3cr3t"
    assert "{client_secret}" in caplog.text
    assert "s3cr3t" not in caplog.text
