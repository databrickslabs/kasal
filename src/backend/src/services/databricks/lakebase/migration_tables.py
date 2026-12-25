"""What the Lakebase migration knows about each Kasal table.

Per-table facts the data copy needs that the source database cannot tell it:
which columns hold JSON, booleans and datetimes (type conversion mappings for
PostgreSQL compatibility), the order tables must be copied in, and the filters
that drop orphaned rows. Each function returns a fresh copy, so a
``LakebaseMigrationService`` instance owns (and may adjust) its own.
"""

from typing import Dict, List


def json_columns_by_table() -> Dict[str, List[str]]:
    """JSON columns, serialized to JSON text for PostgreSQL."""
    return {
        "executionhistory": ["inputs", "result", "partial_results"],
        "llmlog": ["extra_data"],
        "tools": ["config"],
        "agents": ["tools", "tool_configs", "embedder_config", "knowledge_sources"],
        "crews": ["agent_ids", "task_ids", "nodes", "edges"],
        "schema": [
            "schema_definition",
            "field_descriptions",
            "keywords",
            "tools",
            "example_data",
        ],
        "tasks": [
            "tools",
            "tool_configs",
            "context",
            "config",
            "output",
            "callback_config",
        ],
        "memory_backend": ["databricks_config", "custom_config"],
        "flow": ["nodes", "edges", "flow_config"],
        "flow_execution": ["config", "result"],
        "schedule": ["agents_yaml", "tasks_yaml", "inputs"],
        "mcp_server": ["additional_config"],
        "documentation_embedding": ["doc_metadata"],
        "billing": [
            "billing_metadata",
            "model_breakdown",
            "notification_emails",
            "alert_metadata",
        ],
        "chat_history": ["generation_result"],
        "database_config": ["value"],
        "execution_trace": ["output", "trace_metadata"],
        "error_trace": ["error_metadata"],
    }


def boolean_columns_by_table() -> Dict[str, List[str]]:
    """Boolean columns (SQLite stores them as 0/1 integers)."""
    return {
        "agents": [
            "verbose",
            "allow_delegation",
            "cache",
            "memory",
            "allow_code_execution",
            "use_system_prompt",
            "respect_context_window",
        ],
        "billing_alerts": ["is_active"],
        "crews": [],
        "executionhistory": ["planning", "is_stopping"],
        "flows": ["is_active"],
        "flow_executions": [],
        "groups": ["auto_created"],
        "group_users": ["auto_created"],
        "initializationstatus": [],
        "llmlog": [],
        "mcp_servers": ["enabled"],
        "mcp_settings": ["enabled"],
        "memory_backends": ["enabled"],
        "modelconfig": ["extended_thinking", "enabled"],
        "prompttemplate": ["is_active"],
        "schedule": ["enabled"],
        "tasks": ["async_execution", "markdown", "human_input"],
        "tools": ["enabled"],
        "users": ["is_system_admin", "is_personal_workspace_manager"],
    }


def datetime_columns_by_table() -> Dict[str, List[str]]:
    """Datetime columns (SQLite stores them as text)."""
    return {
        "agents": ["created_at", "updated_at"],
        "apikey": ["created_at", "updated_at"],
        "billing_alerts": ["created_at", "updated_at", "triggered_at"],
        "billing_periods": [
            "period_start",
            "period_end",
            "created_at",
            "updated_at",
        ],
        "chat_history": ["timestamp"],
        "crews": ["created_at", "updated_at"],
        "database_configs": ["created_at", "updated_at"],
        "databricksconfig": ["created_at", "updated_at"],
        "documentation_embeddings": ["created_at", "updated_at"],
        "engineconfig": ["created_at", "updated_at"],
        "errortrace": ["created_at"],
        "execution_logs": ["timestamp"],
        "execution_trace": ["created_at"],
        "executionhistory": ["created_at", "updated_at", "start_time", "end_time"],
        "flows": ["created_at", "updated_at"],
        "flow_executions": ["started_at", "completed_at", "created_at"],
        "flow_node_executions": ["started_at", "completed_at", "created_at"],
        "groups": ["created_at", "updated_at"],
        "group_tools": ["created_at"],
        "group_users": ["joined_at", "created_at", "updated_at"],
        "initializationstatus": ["created_at", "updated_at"],
        "llmlog": ["created_at"],
        "llm_usage_billing": [
            "period_start",
            "period_end",
            "created_at",
            "updated_at",
        ],
        "mcp_servers": ["created_at", "updated_at"],
        "mcp_settings": ["created_at", "updated_at"],
        "memory_backends": ["created_at", "updated_at"],
        "modelconfig": ["created_at", "updated_at"],
        "prompttemplate": ["created_at", "updated_at"],
        "refresh_tokens": ["created_at", "expires_at"],
        "schedule": ["created_at", "updated_at", "last_run", "next_run"],
        "schema": ["created_at", "updated_at"],
        "tasks": ["created_at", "updated_at"],
        "taskstatus": ["created_at", "updated_at"],
        "tools": ["created_at", "updated_at"],
        "users": ["created_at", "updated_at", "last_login"],
    }


def dependency_order() -> List[str]:
    """Table dependency ordering for foreign key constraint compliance."""
    return [
        "users",
        "groups",
        "modelconfig",
        "prompttemplate",
        "tools",
        "schema",
        "databricksconfig",
        "engineconfig",
        "memory_backends",
        "mcp_servers",
        "mcp_settings",
        "agents",
        "tasks",
        "crews",
        "flows",
        "schedule",
        "apikey",
        "group_users",
        "group_tools",
        "executionhistory",
        "llmlog",
        "chat_history",
        "execution_logs",
        "errortrace",
        "execution_trace",
        "taskstatus",
        "flow_executions",
        "flow_node_executions",
        "billing_periods",
        "billing_alerts",
        "llm_usage_billing",
        "documentation_embeddings",
        "database_configs",
        "initializationstatus",
        "refresh_tokens",
    ]


def fk_existence_filters() -> Dict[str, str]:
    """FK filters: tables whose rows may reference deleted parents.

    SQLite doesn't enforce FK constraints by default, so orphaned child
    rows accumulate.  PostgreSQL (Lakebase) *does* enforce them, causing
    migration failures.  For each table we list the WHERE clause that
    filters out orphans."""
    return {
        "execution_trace": ('job_id IN (SELECT job_id FROM "executionhistory")'),
        "taskstatus": ('job_id IN (SELECT job_id FROM "executionhistory")'),
        "llm_usage_billing": (
            'execution_id IN (SELECT job_id FROM "executionhistory")'
        ),
        "hitl_approvals": ('execution_id IN (SELECT job_id FROM "executionhistory")'),
    }
