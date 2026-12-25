"""The Databricks Jobs tool's actions and the input schema the agent fills in."""

from __future__ import annotations

from typing import Dict, List, Optional, Union

from pydantic import BaseModel, Field, model_validator

# Valid actions for the tool.
# Actions available to agents. Destructive actions (delete, cancel, cancel_all,
# update) are excluded because agents can be faulty.
#
# SECURITY: 'create' and 'submit' are intentionally NOT supported and their code
# has been removed outright. They would accept arbitrary job_config / task
# definitions, i.e. arbitrary code execution on Databricks compute under the
# shared PAT/SPN identity. The tool is read-mostly and may only trigger
# PRE-EXISTING jobs by id ('run'); it cannot define or submit new code.
VALID_ACTIONS = [
    "list",
    "list_my_jobs",
    "get",
    "get_notebook",
    "run",
    "monitor",
    "get_output",
]

# Actions permanently disabled (arbitrary code execution). Rejected at the schema
# layer (not in VALID_ACTIONS) and again in _run as defense-in-depth.
DISABLED_ACTIONS = ("create", "submit")


class DatabricksJobsToolSchema(BaseModel):
    """Input schema for DatabricksJobsTool."""

    action: str = Field(
        ...,
        description=(
            "Action to perform: 'list' (list all jobs), 'list_my_jobs' (list only your jobs), "
            "'get' (get job details), 'get_notebook' (get notebook content for analysis), "
            "'run' (trigger an EXISTING job run by job_id), 'monitor' (get run status), "
            "'get_output' (get output/results of a completed run). "
            "Note: creating or submitting jobs is not supported (disabled for security)."
        ),
    )
    job_id: Optional[int] = Field(
        None, description="Job ID for get, get_notebook, or run actions"
    )
    run_id: Optional[int] = Field(
        None, description="Run ID for monitor or get_output actions"
    )
    limit: Optional[int] = Field(
        20, description="Maximum number of jobs to list (default: 20)"
    )
    name_filter: Optional[str] = Field(
        None,
        description="Filter jobs by name or ID substring (case-insensitive). Works with 'list' and 'list_my_jobs' actions",
    )
    # ``object`` validates exactly like ``Any`` and publishes the same JSON schema.
    job_params: Optional[Union[Dict[str, object], List[str]]] = Field(
        None,
        description="Custom parameters to pass when running a job or submitting a one-time run. The tool will automatically wrap dict parameters as {'job_params': '<json_string>'}. Your notebook should read dbutils.widgets.get('job_params') and parse the JSON. Use 'get_notebook' action first to analyze parameters. For Python tasks use list: ['--arg1', 'value1'].",
    )

    @model_validator(mode="after")
    def validate_input(self) -> "DatabricksJobsToolSchema":
        """Validate the input parameters based on action."""
        action = self.action.lower()

        if action not in VALID_ACTIONS:
            raise ValueError(
                f"Invalid action '{action}'. Must be one of: {', '.join(VALID_ACTIONS)}"
            )

        if action in ["get", "get_notebook", "run"] and not self.job_id:
            raise ValueError(f"job_id is required for action '{action}'")

        if action in ["monitor", "get_output"] and not self.run_id:
            raise ValueError(f"run_id is required for action '{action}'")

        if action == "run" and self.job_params:
            # Validate job_params is a dictionary or list
            if not isinstance(self.job_params, (dict, list)):
                raise ValueError("job_params must be a dictionary or list")

        return self
