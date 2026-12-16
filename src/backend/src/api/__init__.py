from fastapi import APIRouter

from src.api.a2a_agents_router import router as a2a_agents_router
from src.api.a2a_router import router as a2a_router
from src.api.agent_generation_router import router as agent_generation_router
from src.api.agentbricks_router import router as agentbricks_router

# Note: Memory management and database management routers removed per SDR request
from src.api.agents_router import router as agents_router
from src.api.analytics_export_router import router as analytics_export_router
from src.api.api_keys_router import router as api_keys_router
from src.api.billing_router import router as billing_router
from src.api.builder_generation_router import router as builder_generation_router
from src.api.chat_assets_router import router as chat_assets_router
from src.api.chat_history_router import router as chat_history_router
from src.api.connections_router import router as connections_router
from src.api.converter_router import router as converter_router
from src.api.crew_generation_router import router as crew_generation_router
from src.api.crews_export_router import router as crews_export_router
from src.api.crews_router import router as crews_router
from src.api.database_management_router import router as database_management_router
from src.api.databricks_knowledge_router import router as databricks_knowledge_router
from src.api.databricks_router import router as databricks_router
from src.api.decision_config_router import router as decision_config_router
from src.api.decks_router import router as decks_router
from src.api.dispatcher_router import router as dispatcher_router
from src.api.documentation_embeddings_router import (
    router as documentation_embeddings_router,
)
from src.api.engine_config_router import router as engine_config_router
from src.api.execution_history_router import router as execution_history_router
from src.api.execution_logs_router import logs_router as execution_logs_router
from src.api.execution_logs_router import (
    runs_router,
)
from src.api.execution_trace_router import router as execution_trace_router
from src.api.executions_router import router as executions_router
from src.api.flow_execution_router import router as flow_execution_router
from src.api.flows_router import router as flows_router
from src.api.genie_router import router as genie_router
from src.api.group_router import router as group_router
from src.api.group_tools_router import router as group_tools_router
from src.api.healthcheck_router import router as healthcheck_router
from src.api.hitl_router import router as hitl_router
from src.api.kpi_conversion_router import router as kpi_conversion_router
from src.api.logs_router import router as logs_router
from src.api.mcp_router import router as mcp_router
from src.api.mcp_server_router import router as mcp_server_router
from src.api.memory_backend import router as memory_backend_router
from src.api.mlflow_router import router as mlflow_router
from src.api.models_router import router as models_router
from src.api.powerbi_router import router as powerbi_router
from src.api.prompt_improvement_router import router as prompt_improvement_router
from src.api.prompt_optimization_router import router as prompt_optimization_router
from src.api.publications_router import router as publications_router
from src.api.scheduler_router import router as scheduler_router
from src.api.schemas_router import router as schemas_router
from src.api.skills_router import router as skills_router
from src.api.sse_router import router as sse_router
from src.api.task_generation_router import router as task_generation_router

# DISABLED: Local file uploads are not allowed - use Databricks volumes instead
# from src.api.upload_router import router as upload_router
from src.api.tasks_router import router as tasks_router
from src.api.template_generation_router import router as template_generation_router
from src.api.templates_router import router as templates_router
from src.api.tools_router import router as tools_router
from src.api.triggers_router import router as triggers_router
from src.api.ucmv_learning_router import router as ucmv_learning_router
from src.api.ui_config_router import router as ui_config_router
from src.api.users_router import router as users_router
from src.api.workflow_recipe_router import router as workflow_recipe_router

# Create the main API router
api_router = APIRouter()

# Include all the sub-routers
api_router.include_router(agents_router)
api_router.include_router(crews_router)
# The workspace's own view of what it has published (entity ids for the
# catalogue). The external surfaces below shape their output for agents.
api_router.include_router(publications_router)
# Kasal as an MCP SERVER (what external agents call). Distinct from
# mcp_router above, which is the MCP CLIENT registry.
api_router.include_router(mcp_server_router)
# Kasal as an A2A agent. Same External Invocation Layer underneath as the MCP
# server above — the two are adapters, not parallel implementations.
api_router.include_router(a2a_router)
api_router.include_router(a2a_agents_router)
api_router.include_router(skills_router)
api_router.include_router(decks_router)
api_router.include_router(chat_assets_router)
api_router.include_router(crews_export_router)
api_router.include_router(databricks_router)
api_router.include_router(ui_config_router)
api_router.include_router(decision_config_router)
api_router.include_router(databricks_knowledge_router)
api_router.include_router(powerbi_router)
api_router.include_router(flows_router)
api_router.include_router(healthcheck_router)
api_router.include_router(logs_router)
api_router.include_router(billing_router)
api_router.include_router(models_router)
api_router.include_router(api_keys_router)
api_router.include_router(tasks_router)
api_router.include_router(templates_router)
api_router.include_router(group_tools_router)
api_router.include_router(mlflow_router)

api_router.include_router(schemas_router)
api_router.include_router(tools_router)
# DISABLED: Local file uploads are not allowed - use Databricks volumes instead
# api_router.include_router(upload_router)
api_router.include_router(scheduler_router)
api_router.include_router(triggers_router)
api_router.include_router(agent_generation_router)
api_router.include_router(connections_router)
api_router.include_router(crew_generation_router)
api_router.include_router(task_generation_router)
api_router.include_router(template_generation_router)
api_router.include_router(prompt_improvement_router)
api_router.include_router(prompt_optimization_router)
# History first: its literal /executions/history* routes must be tried before
# executions_router's catch-all GET /executions/{execution_id}, which otherwise
# answers GET /executions/history as the run "history" (404).
api_router.include_router(execution_history_router)
api_router.include_router(executions_router)
api_router.include_router(execution_trace_router)
api_router.include_router(flow_execution_router)
api_router.include_router(runs_router)
api_router.include_router(execution_logs_router)
api_router.include_router(mcp_router)
api_router.include_router(dispatcher_router)
api_router.include_router(builder_generation_router)
api_router.include_router(engine_config_router)
api_router.include_router(users_router)
api_router.include_router(group_router)
api_router.include_router(chat_history_router)
api_router.include_router(workflow_recipe_router)
api_router.include_router(memory_backend_router)
api_router.include_router(documentation_embeddings_router)
api_router.include_router(database_management_router)
api_router.include_router(genie_router)
api_router.include_router(kpi_conversion_router)
api_router.include_router(converter_router)
api_router.include_router(ucmv_learning_router)
api_router.include_router(agentbricks_router)
api_router.include_router(hitl_router)
api_router.include_router(sse_router)
api_router.include_router(analytics_export_router)

__all__ = [
    "api_router",
    "agents_router",
    "crews_router",
    "crews_export_router",
    "databricks_router",
    "databricks_knowledge_router",
    "powerbi_router",
    "flows_router",
    "healthcheck_router",
    "logs_router",
    "models_router",
    "api_keys_router",
    "tasks_router",
    "templates_router",
    "schemas_router",
    "tools_router",
    # "upload_router",  # DISABLED: Local file uploads not allowed
    "scheduler_router",
    "triggers_router",
    "agent_generation_router",
    "connections_router",
    "crew_generation_router",
    "task_generation_router",
    "prompt_improvement_router",
    "prompt_optimization_router",
    "template_generation_router",
    "executions_router",
    "execution_history_router",
    "execution_trace_router",
    "flow_execution_router",
    "mcp_router",
    "dispatcher_router",
    "builder_generation_router",
    "engine_config_router",
    "users_router",
    "runs_router",
    "group_router",
    "chat_history_router",
    "workflow_recipe_router",
    "memory_backend_router",
    "documentation_embeddings_router",
    "database_management_router",
    "genie_router",
    "kpi_conversion_router",
    "converter_router",
    "ucmv_learning_router",
    "agentbricks_router",
    "mlflow_router",
    "hitl_router",
    "sse_router",
    "analytics_export_router",
]
