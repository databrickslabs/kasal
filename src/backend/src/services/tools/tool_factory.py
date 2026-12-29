import asyncio
import logging
from collections.abc import Mapping
from typing import Any, Callable, Dict, Optional, Tuple, Union

from src.schemas.tool import (
    ToolResponse,
)
from src.services.tools.a2a_agent_tool import A2AAgentTool
from src.services.tools.async_bridge import run_async_with_context
from src.services.tools.base import BaseTool

# Import only the CrewAI tools we're keeping
from src.services.tools.image_generation import ImageGenerationTool

# Optional tool classes (None when their module failed to import) — see optional_tools.
from src.services.tools.optional_tools import (  # tests patch these names here
    AgentBricksTool,
    DatabricksDashboardCreatorTool,
    DatabricksJobsTool,
    DatabricksKnowledgeSearchTool,
    GenieSpaceGeneratorTool,
    GenieSpaceSyncTool,
    GenieTool,
    GmailTool,
    MCPTool,
    MeasureConversionPipelineTool,
    MetricViewDeployerTool,
    MetricViewValidatorTool,
    PBIVisualUCMVMapperTool,
    PerplexitySearchTool,
    PipelineConfigGeneratorTool,
    PowerBIConnectorTool,
    PowerBIDaxExecutorTool,
    PowerBIFieldParametersCalculationGroupsTool,
    PowerBIHierarchiesTool,
    PowerBIReportReferencesTool,
    UCMetricViewGeneratorTool,
    UCMVDriftMonitorTool,
    UCMVGenieConfigGeneratorTool,
    UCMVReevaluationTool,
    UCMVSourceLayerTool,
    UCMVWorkbenchTool,
)
from src.services.tools.scrape_website import ScrapeWebsiteTool
from src.services.tools.serper_search import SerperDevTool
from src.services.tools.tool_factory_utils.credentials import ToolCredentialsMixin
from src.services.tools.tool_factory_utils.databricks_builders import (
    build_agentbricks_tool,
    build_genie_tool,
    build_gmail_tool,
    build_jobs_tool,
)
from src.services.tools.tool_factory_utils.execution_inputs import (
    apply_execution_inputs,
)
from src.services.tools.tool_factory_utils.powerbi_builders import (
    POWERBI_TOOLS,
    build_powerbi_tool,
    log_override_check,
)
from src.services.tools.tool_factory_utils.search_builders import (
    map_serper_endpoint,
    perplexity_kwargs,
    serper_kwargs,
)
from src.services.tools.tool_policies import (
    merge_tool_config_override,
    stamp_tool_policies,
)
from src.utils.auth_store import AuthStoreNotRegistered
from src.utils.encryption_utils import (
    EncryptionUtils,
)

# SECURITY: mask decrypted secrets (PATs, client_secret, api_key, password,
# access_token, ...) before they are written to logs / the volume log sink.
from src.utils.sensitive_data_utils import mask_sensitive_fields

# Setup logger
logger = logging.getLogger(__name__)

# What create_tool returns: a tool, a list of tools (MCP / A2A fan-out), the
# ``(True, [])`` MCPTool marker, or None when nothing could be built.
ToolBuildResult = Optional[Union[BaseTool, list, Tuple[bool, list]]]
# A registered tool class, as the factory calls it. MCPTool is registered only as
# a marker and never instantiated through this.
_ToolCtor = Callable[..., BaseTool]

# Tools built through the generic branch of ``create_tool`` that need a provider
# key. The key is read from the workspace's ApiKeysService and passed as
# ``api_key`` — never through os.environ, which every workspace shares.
_TOOL_API_KEY_NAMES: Dict[str, str] = {
    "Image Generation Tool": "OPENAI_API_KEY",
}


class ToolFactory(ToolCredentialsMixin):
    def __init__(
        self,
        config: Any,
        api_keys_service: Optional[Any] = None,
        user_token: Optional[str] = None,
    ) -> None:
        """
        Initialize the tool factory with configuration

        Args:
            config: Configuration dictionary for the factory
            api_keys_service: Optional ApiKeysService for retrieving API keys
            user_token: User access token for OAuth authentication
        """
        self.config = config
        self.api_keys_service = api_keys_service
        # The loop api_keys_service's session belongs to; set by create().
        self._service_loop: Optional[asyncio.AbstractEventLoop] = None
        self.user_token = user_token
        # Store tools by both ID and title for easy lookup
        self._available_tools: Dict[str, ToolResponse] = {}
        self._tool_implementations: Dict[str, Any] = {}

        # Map tool names to their implementations - ONLY THE TOOLS WE'RE KEEPING
        self._tool_implementations = {
            "PerplexityTool": PerplexitySearchTool,
            "Image Generation Tool": ImageGenerationTool,
            "SerperDevTool": SerperDevTool,
            "ScrapeWebsiteTool": ScrapeWebsiteTool,
            "GenieTool": GenieTool,
            "AgentBricksTool": AgentBricksTool,
            "DatabricksJobsTool": DatabricksJobsTool,
            "DatabricksKnowledgeSearchTool": DatabricksKnowledgeSearchTool,
            "Gmail": GmailTool,
            "GmailTool": GmailTool,  # alias used when referenced by class name
            # A2A remote-agent delegation. Registered under BOTH the seeded
            # title and the class name because the lookup below is by title and
            # returns None for anything missing — a branch further down cannot
            # rescue a tool the map does not know.
            "Remote Agent": A2AAgentTool,
            "A2AAgentTool": A2AAgentTool,
        }

        # Optional tools (None when their module failed to import), by seeded title.
        optional: Tuple[Tuple[str, object], ...] = (
            ("MCPTool", MCPTool),
            ("PowerBIConnectorTool", PowerBIConnectorTool),
            ("Measure Conversion Pipeline", MeasureConversionPipelineTool),
            ("Power BI Hierarchies Tool", PowerBIHierarchiesTool),
            (
                "Power BI Field Parameters & Calculation Groups Tool",
                PowerBIFieldParametersCalculationGroupsTool,
            ),
            ("Power BI Report References Tool", PowerBIReportReferencesTool),
            ("Power BI DAX Executor", PowerBIDaxExecutorTool),
            ("UC Metric View Generator", UCMetricViewGeneratorTool),
            ("Metric View Deployer", MetricViewDeployerTool),
            ("Metric View Validator", MetricViewValidatorTool),
            ("UCMV Re-evaluation", UCMVReevaluationTool),
            ("UCMV Drift Monitor", UCMVDriftMonitorTool),
            ("UCMV Source Layer Manager", UCMVSourceLayerTool),
            ("UCMV Workbench", UCMVWorkbenchTool),
            ("Pipeline Config Generator", PipelineConfigGeneratorTool),
            ("Genie Space Generator", GenieSpaceGeneratorTool),
            ("Genie Space Sync", GenieSpaceSyncTool),
            ("UCMV Genie Space Config Generator", UCMVGenieConfigGeneratorTool),
            ("PBI Visual-UCMV Mapper", PBIVisualUCMVMapperTool),
            ("Databricks Dashboard Creator", DatabricksDashboardCreatorTool),
        )
        for title, tool_class in optional:
            if tool_class is not None:
                self._tool_implementations[title] = tool_class

        # Initialize _initialized flag
        self._initialized = False

    @classmethod
    async def create(
        cls,
        config: Any,
        api_keys_service: Optional[Any] = None,
        user_token: Optional[str] = None,
    ) -> "ToolFactory":
        """
        Async factory method to create and initialize a ToolFactory instance.

        Args:
            config: Configuration dictionary for the factory
            api_keys_service: Optional ApiKeysService for retrieving API keys
            user_token: User access token for OAuth authentication

        Returns:
            Initialized ToolFactory instance
        """
        instance = cls(config, api_keys_service, user_token)
        instance._service_loop = asyncio.get_running_loop()
        await instance.initialize()
        return instance

    async def initialize(self) -> None:
        """Initialize the tool factory asynchronously"""
        if not self._initialized:
            try:
                await self._load_available_tools_async()

                # API keys are NOT pre-loaded into os.environ: the process
                # environment is shared by every workspace a request serves, so a
                # key written there leaks across tenants. Each tool that needs a
                # key receives it explicitly at construction (see _get_api_key).

                self._initialized = True
            except Exception as e:
                logger.error(f"Error during async initialization: {e}")
                raise

    async def _load_available_tools_async(self) -> None:
        """Load all available tools from the service asynchronously"""
        try:
            # Get services using session factory
            from src.db.session import routed_scoped_session
            from src.services.tools.tool_service import ToolService
            from src.utils.user_context import GroupContext

            async with routed_scoped_session() as session:
                # Create tool service with session
                tool_service = ToolService(session)

                # Group-aware: prefer loading tools for the current group if provided in config
                group_id = None
                try:
                    group_id = (
                        self.config.get("group_id")
                        if isinstance(self.config, dict)
                        else None
                    )
                except Exception:
                    group_id = None

                if group_id:
                    group_context = GroupContext(group_ids=[group_id])
                    tools_response = await tool_service.get_enabled_tools_for_group(
                        group_context
                    )
                else:
                    tools_response = await tool_service.get_all_tools()
                tools = tools_response.tools

                # Store tools by both title and ID
                self._available_tools = {}
                for tool in tools:
                    self._available_tools[tool.title] = tool
                    self._available_tools[str(tool.id)] = (
                        tool  # Convert ID to string since it might come as string from config
                    )

                logger.info(
                    f"Loaded {len(tools)} tools from service (group_id={group_id})"
                )
                logger.debug(f"Available tools: {[f'{t.id}:{t.title}' for t in tools]}")
        except Exception as e:
            logger.error(f"Error loading available tools: {str(e)}")
            import traceback

            logger.error(traceback.format_exc())

    def get_tool_info(self, tool_identifier: Union[str, int]) -> Optional[ToolResponse]:
        """
        Get tool information by ID or title

        Args:
            tool_identifier: Either the tool's ID (int or str) or title (str)

        Returns:
            Tool object if found, None otherwise
        """
        # Convert integer IDs to strings for dictionary lookup
        if isinstance(tool_identifier, int):
            tool_identifier = str(tool_identifier)

        tool = self._available_tools.get(tool_identifier)

        if tool:
            logger.info(
                f"Found tool: ID={getattr(tool, 'id', 'N/A')}, title={getattr(tool, 'title', 'N/A')}"
            )
        else:
            logger.warning(
                f"Tool '{tool_identifier}' not found in available tools. Available IDs and titles are: {list(self._available_tools.keys())}"
            )

        return tool

    async def _get_api_key_async(self, key_name: str) -> Optional[str]:
        """Get an API key: through the shared service on its own loop, else on a
        private session. The sync builders call this on a throwaway loop in a
        worker thread (_run_in_new_loop); querying the shared session there binds
        its asyncpg connection to a loop closed a moment later, and the owner's
        commit then fails "another operation is in progress" (a chat turn that
        had answered ended FAILED)."""
        try:
            on_service_loop = self._service_loop in (None, asyncio.get_running_loop())
            if self.api_keys_service and on_service_loop:
                try:
                    api_key = await self.api_keys_service.find_by_name(key_name)
                    if api_key and api_key.encrypted_value:
                        # Decrypt the value
                        decrypted_value = EncryptionUtils.decrypt_value(
                            api_key.encrypted_value
                        )

                        logger.info(f"Using {key_name} from service directly")
                        return decrypted_value
                    else:
                        logger.warning(f"{key_name} not found via service")
                        return None
                except Exception as e:
                    logger.error(
                        f"Error with existing API keys service for {key_name}: {str(e)}"
                    )
                    # Fall through to the alternative method

            # Fallback to creating a new API keys service instance on its own
            # session. Import here to avoid circular imports.
            #
            # _smart, NOT _with_fresh_engine: the latter pins the operation to the
            # LOCAL engine (it imports nullpool_engine from db.session directly),
            # with no is_lakebase_enabled() check and no way to reach Lakebase. On
            # a Lakebase deployment this read therefore ran against a database
            # holding no apikey rows and reported the key as missing — the tool
            # then failed with "Perplexity API key is required. Please configure
            # it in the API Keys settings." for a key that WAS configured
            # (verified: the row was in Lakebase, saved 10s before the run).
            # _smart honours the router and falls back to this same local engine
            # when Lakebase is off, so local/SQLite behaviour is unchanged.
            from src.db.loop_operations import execute_db_operation_smart

            # Get group_id from config or api_keys_service
            group_id = (
                self.config.get("group_id") if isinstance(self.config, dict) else None
            )

            # If not in config, try to get from api_keys_service
            if not group_id and self.api_keys_service:
                group_id = getattr(self.api_keys_service, "group_id", None)

            async def _get_key_on_own_session(session: Any) -> Optional[str]:
                from src.services.settings.api_keys import ApiKeysService

                # SECURITY: Create service with group_id for multi-tenant isolation
                api_keys_service = ApiKeysService(session, group_id=group_id)
                api_key = await api_keys_service.find_by_name(key_name)

                if api_key and api_key.encrypted_value:
                    # Decrypt the value
                    return EncryptionUtils.decrypt_value(api_key.encrypted_value)
                return None

            # Own session (router-selected) to avoid transaction conflicts
            own_session_value = await execute_db_operation_smart(
                _get_key_on_own_session
            )

            if own_session_value:
                logger.info(f"Using {key_name} from isolated database operation")
                return own_session_value
            else:
                logger.warning(f"{key_name} not found via isolated database operation")
                return None

        except Exception as e:
            logger.error(f"Error getting {key_name} from service: {str(e)}")
            import traceback

            logger.error(traceback.format_exc())
            return None

    def _get_api_key(self, key_name: str) -> Optional[str]:
        """Get an API key from sync code, with or without a running loop.

        Runs on a private loop with the caller's ContextVars; see
        _get_api_key_async for why the shared service is not queried there.
        """
        try:
            from src.services.tools.async_bridge import run_async_with_context

            return run_async_with_context(self._get_api_key_async(key_name))
        except Exception as e:
            logger.error(f"Error getting {key_name} from service: {str(e)}")
            import traceback

            logger.error(traceback.format_exc())
            # Don't halt execution completely if the API key retrieval fails
            logger.warning(f"Continuing without {key_name}")
            return None

    def create_tool(
        self,
        tool_identifier: Union[str, int],
        result_as_answer: bool = False,
        tool_config_override: Optional[Dict[str, Any]] = None,
    ) -> ToolBuildResult:
        """
        Create a tool instance based on its identifier.

        Args:
            tool_identifier: Either the tool's ID (int or str) or title (str)
            result_as_answer: Whether the tool's result should be treated as the final answer
            tool_config_override: Optional configuration overrides for this specific tool instance

        Returns:
            Tool instance if successfully created, None otherwise
        """
        # _create_tool_impl pops the policy keys out of the merged config (they
        # must not reach `tool_class(**tool_config)`) and stashes them here;
        # stamp them on the instance(s) so the engine hooks read one attribute
        # regardless of which branch built the tool.
        self._pending_policies: Dict[str, Dict[str, Any]] = {}
        result = self._create_tool_impl(
            tool_identifier, result_as_answer, tool_config_override
        )
        stamp_tool_policies(result, getattr(self, "_pending_policies", {}))
        return result

    def _service_pat(self) -> Optional[str]:
        """The workspace's DATABRICKS_API_KEY from the API Keys service."""
        return self._call_in_new_loop(self._get_api_key_async, "DATABRICKS_API_KEY")

    # ------------------------------------------------------------------
    # One builder per tool that needs more than its configuration. The
    # Databricks ones (Jobs, Genie, AgentBricks, Gmail) live in
    # tool_factory_utils/databricks_builders; the credential plumbing they
    # share in tool_factory_utils/credentials.
    # ------------------------------------------------------------------

    def _build_knowledge_search_tool(
        self, tool_config: Dict[str, object]
    ) -> ToolBuildResult:
        """DatabricksKnowledgeSearchTool searches ALL of the group's documents, so
        it gets no execution_id."""
        try:
            auth_valid, auth_message = self._call_in_new_loop(
                self._validate_databricks_auth
            )
            if not auth_valid:
                logger.warning(
                    "[TOOL_FACTORY] Databricks authentication validation failed: %s",
                    auth_message,
                )
                logger.warning(
                    "[TOOL_FACTORY] Proceeding with tool creation - authentication may be available through environment variables or fallback methods"
                )
            else:
                logger.info(
                    "[TOOL_FACTORY] Databricks authentication validated: %s",
                    auth_message,
                )
        except AuthStoreNotRegistered:
            raise  # fail closed: never build as if no credential existed
        except Exception as e:
            logger.error(
                "[TOOL_FACTORY] Error validating Databricks auth: %s", e, exc_info=True
            )
            logger.warning(
                "[TOOL_FACTORY] Proceeding with tool creation despite validation error"
            )

        # Tool-specific config first (file_paths, agent_id from task
        # tool_configs), then the run's identity, which no config replaces.
        factory_config = self.config if isinstance(self.config, Mapping) else {}
        tool_args = {
            **(tool_config if isinstance(tool_config, dict) else {}),
            "group_id": factory_config.get("group_id", "default"),
            # DO NOT PASS execution_id - we want to search all documents!
            "user_token": self.user_token,
            # Per-user isolation where the engine sets user_email (crew runs);
            # chat and flow leave it unset and search the whole group.
            "user_email": factory_config.get("user_email"),
        }
        # Keys only: tool_args carries the user's token (audit H6/N4).
        logger.debug(
            "[TOOL_FACTORY] DatabricksKnowledgeSearchTool args: %s",
            sorted(tool_args),
        )

        if DatabricksKnowledgeSearchTool is None:  # its module failed to import
            return None
        return DatabricksKnowledgeSearchTool(**tool_args)

    def _build_generic_tool(
        self,
        tool_name: str,
        tool_class: _ToolCtor,
        tool_config: Dict[str, object],
        result_as_answer: bool,
    ) -> BaseTool:
        """Any other tool (ScrapeWebsiteTool, ImageGenerationTool, ...) takes its
        configuration as keyword arguments."""
        # A tool that needs a provider key gets THIS workspace's key,
        # passed explicitly, never through the shared process env.
        key_name = _TOOL_API_KEY_NAMES.get(tool_name)
        if key_name:
            tool_config = dict(tool_config or {})
            if not tool_config.get("api_key"):
                tool_config["api_key"] = self._get_api_key(key_name)
        if tool_config and isinstance(tool_config, dict):
            # Prefer result_as_answer from DB/merged config over the parameter default
            tool_config["result_as_answer"] = result_as_answer or tool_config.get(
                "result_as_answer", False
            )
            logger.info(
                "Creating %s with config parameters: %s",
                tool_name,
                list(tool_config.keys()),
            )
            return tool_class(**tool_config)
        logger.info(
            "Creating %s with default parameters and result_as_answer=%s",
            tool_name,
            result_as_answer,
        )
        return tool_class(result_as_answer=result_as_answer)

    def _build_search_tool(
        self,
        tool_name: str,
        tool_class: _ToolCtor,
        tool_config: Dict[str, object],
        result_as_answer: bool,
    ) -> BaseTool:
        """Perplexity or Serper, with THIS workspace's key from its ApiKeysService,
        never the process environment (shared by every tenant)."""
        if tool_name == "PerplexityTool":
            api_key = tool_config.get("api_key", "")
            final_api_key = api_key or self._get_api_key("PERPLEXITY_API_KEY")
            return tool_class(
                **perplexity_kwargs(tool_config, final_api_key, result_as_answer)
            )
        map_serper_endpoint(tool_config)
        api_key = tool_config.get("serper_api_key", "")
        final_api_key = api_key or self._get_api_key("SERPER_API_KEY")
        return tool_class(**serper_kwargs(tool_config, final_api_key, result_as_answer))

    def _build_tool(
        self,
        tool_name: str,
        tool_class: _ToolCtor,
        tool_config: Dict[str, object],
        tool_config_override: Optional[Dict[str, object]],
        result_as_answer: bool,
    ) -> ToolBuildResult:
        """Build the tool ``tool_name`` from its merged configuration."""
        if tool_name in ("PerplexityTool", "SerperDevTool"):
            return self._build_search_tool(
                tool_name, tool_class, tool_config, result_as_answer
            )
        if tool_name == "DatabricksJobsTool":
            return build_jobs_tool(self, tool_class, tool_config, result_as_answer)
        if tool_name == "GenieTool":
            return build_genie_tool(
                self, tool_class, tool_config, tool_config_override, result_as_answer
            )
        if tool_name in ("Gmail", "GmailTool"):
            return build_gmail_tool(
                self, tool_class, tool_config, tool_config_override, result_as_answer
            )
        if tool_name == "AgentBricksTool":
            return build_agentbricks_tool(
                self, tool_class, tool_config, tool_config_override, result_as_answer
            )
        if tool_name == "DatabricksKnowledgeSearchTool":
            return self._build_knowledge_search_tool(tool_config)
        if tool_name in ("A2AAgentTool", "Remote Agent"):
            # One entry can produce several tools (one per attached remote),
            # so this returns a list.
            from src.services.tools.a2a_tool_builder import build_a2a_tools

            return run_async_with_context(
                build_a2a_tools(
                    tool_config=tool_config,
                    user_token=self.user_token,
                    group_ids=self._group_ids_for_tools(),
                    result_as_answer=result_as_answer,
                ),
                timeout=60,
            )
        if tool_name == "MCPTool":
            # A marker: the MCP tools themselves are created by
            # MCPIntegration.create_mcp_tools_for_task in task_adapter.py, from
            # tool_configs.MCP_SERVERS, before this runs. (True, []) tells
            # task_adapter this is the marker (a no-op).
            logger.info(
                "MCPTool selected - MCP tools are managed by MCPIntegration via tool_configs.MCP_SERVERS"
            )
            return (True, [])
        if tool_name in POWERBI_TOOLS:
            return build_powerbi_tool(
                tool_name, tool_class, tool_config, result_as_answer
            )
        return self._build_generic_tool(
            tool_name, tool_class, tool_config, result_as_answer
        )

    def _create_tool_impl(
        self,
        tool_identifier: Union[str, int],
        result_as_answer: bool = False,
        tool_config_override: Optional[Dict[str, Any]] = None,
    ) -> ToolBuildResult:
        # Get tool info from our cached tools obtained from the service
        tool_info = self.get_tool_info(tool_identifier)
        if not tool_info:
            logger.error(
                "Tool '%s' not found. Please ensure the tool is registered.",
                tool_identifier,
            )
            return None

        tool_id = getattr(tool_info, "id", None)
        tool_title = getattr(tool_info, "title", None)
        logger.info("Creating tool with ID=%s, title=%s", tool_id, tool_title)

        # Look up the implementation class based on the tool's title
        if not hasattr(self, "_tool_implementations") or not self._tool_implementations:
            logger.error("Tool implementations dictionary not initialized")
            return None

        tool_name = tool_info.title
        tool_class: Optional[_ToolCtor] = self._tool_implementations.get(tool_name)
        if not tool_class:
            logger.warning("No implementation found for tool '%s'", tool_name)
            return None

        try:
            base_config = (
                tool_info.config
                if hasattr(tool_info, "config") and tool_info.config is not None
                else {}
            )

            # The override (agent/task/run tool_configs) wins the merge, minus the
            # keys it may not set and any teamspace credential for an endpoint it
            # moved (tool_policies). Policies are popped here and stamped by
            # `create_tool`. Every builder sees only the cleaned override.
            tool_config_override, tool_config, self._pending_policies = (
                merge_tool_config_override(tool_name, base_config, tool_config_override)
            )

            # MASK sensitive fields (client_secret, tokens, passwords) so they
            # never land in crew.log / flow.log in cleartext.
            logger.info(
                "[ToolFactory] %s - base_config from tool_info: %s",
                tool_name,
                mask_sensitive_fields(base_config),
            )
            logger.info(
                "[ToolFactory] %s - tool_config_override received: %s",
                tool_name,
                mask_sensitive_fields(tool_config_override or {}),
            )

            # {placeholder} values in the config come from the run's inputs
            apply_execution_inputs(self.config, tool_name, tool_config)
            logger.info(
                "[ToolFactory] %s config (after merge): %s",
                tool_name,
                mask_sensitive_fields(tool_config),
            )
            log_override_check(
                tool_name, base_config, tool_config_override, tool_config
            )
            return self._build_tool(
                tool_name,
                tool_class,
                tool_config,
                tool_config_override,
                result_as_answer,
            )

        except AuthStoreNotRegistered:
            # Fail closed: a process that never registered the auth store must
            # fail loudly, never build a tool as if no credential existed.
            raise
        except Exception as e:
            logger.error("Error creating tool '%s': %s", tool_name, e)
            import traceback

            logger.error(traceback.format_exc())
            return None

    def cleanup(self) -> None:
        """
        Clean up resources used by the factory
        """
        logger.info("Cleaning up tool factory resources")

    def __del__(self) -> None:
        """Cleanup resources when the object is garbage collected"""
        self.cleanup()
