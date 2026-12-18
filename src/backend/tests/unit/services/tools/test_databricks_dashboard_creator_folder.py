"""DatabricksDashboardCreatorTool creates the ``parent_path`` folder it publishes to.

A live run's dashboard folder did not exist: the Lakeview create answered HTTP 404
("Path (...) doesn't exist"). The tool creates the folder (workspace mkdirs) and sends the
create once more."""

from unittest.mock import patch

import pytest

from src.services.tools.databricks_dashboard_creator_tool import (
    DatabricksDashboardCreatorTool,
)


class TestMissingFolder:
    def test_a_missing_folder_is_created_and_the_create_sent_again(self):
        """A live run's parent_path folder did not exist: the create answered HTTP 404
        ("Path (...) doesn't exist"). The folder is created (mkdirs) and the create retried.
        """
        tool = DatabricksDashboardCreatorTool()
        missing_folder = {
            "error_code": "NOT_FOUND",
            "message": "Path (/Users/someone@example.com/kasal-e2e) doesn't exist.",
        }
        with patch.object(
            tool,
            "_api_request",
            side_effect=[
                (404, {"error_code": "RESOURCE_DOES_NOT_EXIST"}),  # no such dashboard
                (404, missing_folder),  # create: the folder is missing
                (200, {}),  # mkdirs
                (200, {"dashboard_id": "new-2"}),  # create again
            ],
        ) as api:
            created = tool._create_or_update_dashboard(
                "https://test.azuredatabricks.net",
                {},
                "x",
                "{}",
                "wh",
                "/Users/someone@example.com/kasal-e2e",
            )
        assert created[0] == "new-2" and created[2] == "created"
        mkdirs = api.call_args_list[2].args
        assert mkdirs[0] == "POST" and mkdirs[1].endswith("/api/2.0/workspace/mkdirs")
        assert mkdirs[3] == {"path": "/Users/someone@example.com/kasal-e2e"}

    def test_a_folder_that_cannot_be_created_is_named_in_the_error(self):
        tool = DatabricksDashboardCreatorTool()
        missing_folder = {"message": "Path (/Users/x/y) doesn't exist."}
        with patch.object(
            tool,
            "_api_request",
            side_effect=[
                (404, {}),
                (404, missing_folder),
                (403, {"error_code": "PERMISSION_DENIED"}),
            ],
        ):
            with pytest.raises(RuntimeError, match="could not be created"):
                tool._create_or_update_dashboard(
                    "https://test.azuredatabricks.net",
                    {},
                    "x",
                    "{}",
                    "wh",
                    "/Users/x/y",
                )

    def test_another_404_is_not_taken_for_a_missing_folder(self):
        tool = DatabricksDashboardCreatorTool()
        with patch.object(
            tool,
            "_api_request",
            side_effect=[(404, {}), (404, {"error_code": "ENDPOINT_NOT_FOUND"})],
        ) as api:
            with pytest.raises(RuntimeError, match="HTTP 404"):
                tool._create_or_update_dashboard(
                    "https://test.azuredatabricks.net", {}, "x", "{}", "wh", "/W"
                )
        assert len(api.call_args_list) == 2
