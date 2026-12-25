"""Service for crew generation operations.

Turns a natural-language description into a persisted crew. There are four ways
to do that and they share almost nothing but the LLM client, so each lives in its
own module under ``crew_generation/`` and is mixed in below:

* ``CompleteGenerationMixin``     — one-shot ``/create-crew``
* ``ProgressiveGenerationMixin``  — streaming ``/create-crew-streaming`` (canvas chat + ChatMode)
* ``ConversationGenerationMixin`` — ``/from-conversation``
* ``ChatFastPathMixin``           — ChatMode's single-agent answer mode
* ``RecipeHooksMixin``            — workflow-recipe reuse, used by the strategies above

What stays HERE is the shared infrastructure every strategy needs: the session and
repositories, LLM-interaction logging, prompt-template assembly and tool
resolution. The ChatMode run-config builder is ``crew/run_config.py``;
``build_crew_config_from_generated`` below is its entry point.

Mixins rather than composition, deliberately: the split is then pure movement —
every method still reads ``self`` exactly as it did in the single 2,332-line file,
and no call site changes.
"""

import logging
import traceback
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from src.repositories.crew_generator_repository import CrewGeneratorRepository
from src.repositories.log_repository import LLMLogRepository
from src.schemas.tool import ToolResponse
from src.services.catalog.templates import TemplateService
from src.services.execution.logs.llm_log_service import LLMLogService
from src.services.generation.crew import (
    ChatFastPathMixin,
    CompleteGenerationMixin,
    ConversationGenerationMixin,
    ProgressiveGenerationMixin,
    RecipeHooksMixin,
)
from src.services.generation.crew.run_config import (
    ANSWER_FROM_CONVERSATION_RULE as ANSWER_FROM_CONVERSATION_RULE,
)
from src.services.generation.crew.run_config import (
    build_run_config,
)
from src.services.tools.tool_service import ToolService
from src.utils.user_context import GroupContext

if TYPE_CHECKING:  # imported for the annotation only, no runtime cost
    from src.schemas.crew import CrewStreamingRequest

logger = logging.getLogger(__name__)


def _tool_as_dict(tool_detail: ToolResponse) -> Optional[Dict[str, object]]:
    """A catalog tool as a detail dict, sure to carry a name and description."""
    if not tool_detail:
        return None
    if hasattr(tool_detail, "model_dump"):
        tool_dict = tool_detail.model_dump()
    else:
        # If it's already a dictionary or has __dict__
        tool_dict = (
            tool_detail.__dict__
            if hasattr(tool_detail, "__dict__")
            else dict(tool_detail)
        )
    if "name" not in tool_dict and hasattr(tool_detail, "title"):
        tool_dict["name"] = tool_detail.title
    if "description" not in tool_dict and hasattr(tool_detail, "description"):
        tool_dict["description"] = tool_detail.description
    return tool_dict


def _placeholder_tool(
    name: object, description: object, tool_id: object
) -> Dict[str, object]:
    return {"name": name, "description": description, "id": tool_id}


@dataclass(frozen=True)
class _ToolCatalog:
    """The tool service's tools, looked up by title or by id."""

    by_name: Dict[str, ToolResponse]
    by_id: Dict[str, ToolResponse]

    @classmethod
    def of(cls, tools: List[ToolResponse]) -> "_ToolCatalog":
        return cls(
            by_name={tool.title: tool for tool in tools if hasattr(tool, "title")},
            by_id={str(tool.id): tool for tool in tools if hasattr(tool, "id")},
        )

    def detail_for(self, identifier: object) -> Optional[Dict[str, object]]:
        """The detail dict for one identifier, a placeholder, or None to skip it.

        An identifier is a tool name or id, or a dict with ``name`` and/or ``id``.
        """
        if isinstance(identifier, str):
            return self._detail_for_name_or_id(identifier)
        if isinstance(identifier, dict):
            return self._detail_for_mapping(identifier)
        logger.warning(f"Unknown tool identifier format: {identifier}")
        return None

    def _detail_for_name_or_id(self, identifier: str) -> Optional[Dict[str, object]]:
        if identifier in self.by_name:
            return _tool_as_dict(self.by_name[identifier])
        if identifier in self.by_id:
            return _tool_as_dict(self.by_id[identifier])
        logger.warning(f"Tool not found: {identifier}")
        # Add a placeholder with just the name
        return _placeholder_tool(identifier, f"A tool named {identifier}", identifier)

    def _detail_for_mapping(
        self, identifier: Dict[str, object]
    ) -> Optional[Dict[str, object]]:
        name = identifier.get("name")
        tool_id = identifier.get("id")
        if name and name in self.by_name:
            return _tool_as_dict(self.by_name[name])
        if tool_id and str(tool_id) in self.by_id:
            return _tool_as_dict(self.by_id[str(tool_id)])
        if name:
            # If we have a name but no match, add it as is
            logger.warning(f"Tool not found by name: {name}")
            description = identifier.get("description", f"A tool named {name}")
            # Use ID if available, otherwise use name
            return _placeholder_tool(name, description, tool_id or name)
        logger.warning(f"Invalid tool identifier, missing name or id: {identifier}")
        return None


class CrewGenerationService(
    CompleteGenerationMixin,
    ProgressiveGenerationMixin,
    ConversationGenerationMixin,
    ChatFastPathMixin,
    RecipeHooksMixin,
):
    """Service for crew generation operations."""

    def __init__(self, session: Any):
        """
        Initialize the service with database session.

        Args:
            session: Database session from dependency injection
        """
        self.session = session
        # Initialize log service with repository using the same session
        self.log_service = LLMLogService(LLMLogRepository(session))
        self.tool_service = None  # Will be initialized when needed
        # Initialize the crew generator repository with session
        self.crew_generator_repository = CrewGeneratorRepository(session)
        logger.info("Initialized CrewGeneratorRepository during service creation")

    async def _log_llm_interaction(
        self,
        endpoint: str,
        prompt: str,
        response: str,
        model: str,
        status: str = "success",
        error_message: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> None:
        """
        Log LLM interaction using the log service.

        Args:
            endpoint: API endpoint that was called
            prompt: Input prompt text
            response: Response from the LLM
            model: Model used for generation
            status: Status of the interaction ('success' or 'error')
            error_message: Error message if status is 'error'
        """
        try:
            await self.log_service.create_log(
                endpoint=endpoint,
                prompt=prompt,
                response=response,
                model=model,
                status=status,
                error_message=error_message,
                group_context=group_context,
            )
            logger.info(f"Logged {endpoint} interaction to database")
        except Exception as e:
            logger.error(f"Failed to log LLM interaction: {str(e)}")
            logger.error(f"Traceback: {traceback.format_exc()}")

    async def _prepare_prompt_template(
        self,
        tools: List[Dict[str, Any]],
        group_context: Optional[GroupContext],
        prompt: Optional[str] = None,
    ) -> str:
        """
        Prepare the prompt template (with group/user appended overrides) and tool descriptions.

        Args:
            tools: List of tool dictionaries, each containing name, description, parameters, etc.
            group_context: Current request's group context

        Returns:
            str: Complete system message with tools context

        Raises:
            ValueError: If prompt template is not found
        """
        # Get composed prompt template from database using the TemplateService
        system_message = await TemplateService.get_effective_template_content(
            "generate_crew", group_context
        )

        if not system_message:
            raise ValueError(
                "Required prompt template 'generate_crew' not found in database"
            )

        # NOTE: the generation templates are format-neutral (content/structure only,
        # never HTML/CSS/JS). Output formatting is owned entirely by the shared A2UI
        # composer (a2ui_runner), which composes a surface post-execution, so no
        # per-call directive is prepended here.

        # Build tools context for the prompt with detailed descriptions
        tools_context = ""
        if tools:
            tools_context = "\n\nAvailable tools:\n"
            for tool in tools:
                # Generation only needs the tool NAME + short description to decide
                # assignments; parameter schemas matter at execution, not here.
                # Omitting them keeps the prompt small (it scales with tool count)
                # without changing which tools the model picks.
                name = tool.get("name", "Unknown Tool")
                description = tool.get("description", "No description available")
                tools_context += f"- {name}: {description}\n"

            tools_context += "\n\nEnsure that agents and tasks only use tools from this list. Assign tools to agents based on their capabilities and the tools' functionalities."

            # Add specific usage example for the NL2SQLTool if it's in the tools list
            if any(tool.get("name") == "NL2SQLTool" for tool in tools):
                tools_context += "\n\nFor NL2SQLTool, use the following format for input: {'sql_query': <your_query>}"

        # Bias the generator toward GenieTool for internal-data questions when it's
        # available — otherwise Auto-format prompts ("most effective campaign") get a
        # web-research crew (Perplexity) and never surface the Genie-space picker.
        if any(tool.get("name") == "GenieTool" for tool in (tools or [])):
            from src.seeds.prompt_templates import GENIE_ROUTING_DIRECTIVE

            tools_context += f"\n{GENIE_ROUTING_DIRECTIVE}"
            logger.info(
                "[GenieRouting] generate_crew: applied Genie routing directive (GenieTool available)"
            )

        # Add tools context to the system message. Exemplars are appended by the
        # caller: it owns the recipe decision (including the holdout arm) because
        # it is also what records the trial once generation has produced ids.
        return system_message + tools_context

    def _safe_get_attr(self, obj: Any, attr: str, default: Any = None) -> Any:
        """
        Safely get an attribute from an object, whether it's a dictionary or an object.

        Args:
            obj: The object or dictionary to get the attribute from
            attr: The attribute name to get
            default: The default value to return if the attribute is not found

        Returns:
            The attribute value or default
        """
        if hasattr(obj, "get") and callable(obj.get):
            # Dictionary-like access
            return obj.get(attr, default)
        elif hasattr(obj, attr):
            # Object attribute access
            return getattr(obj, attr, default)
        else:
            return default

    def _create_tool_name_to_id_map(
        self, tools: List[Dict[str, Any]]
    ) -> Dict[str, str]:
        """
        Create a mapping from tool names to tool IDs.

        Args:
            tools: List of tool dictionaries

        Returns:
            Dict mapping tool names to their IDs
        """
        name_to_id = {}
        for tool in tools:
            # Use title as name if available
            name = tool.get("title") or tool.get("name")
            tool_id = tool.get("id")

            if name and tool_id:
                # Ensure ID is a string
                name_to_id[name] = str(tool_id)

                # Also add the original name as a key if different from title
                if "name" in tool and tool["name"] != name:
                    name_to_id[tool["name"]] = str(tool_id)

        return name_to_id

    async def _get_tool_details(
        self, tool_identifiers: List[Any], tool_service: ToolService
    ) -> List[Dict[str, Any]]:
        """
        Get detailed information about tools from the tool service.

        This handles different possible input formats:
        - List of strings (tool names or IDs)
        - List of dictionaries with at least 'name' or 'id' fields

        Args:
            tool_identifiers: List of tool identifiers in any supported format
            tool_service: ToolService instance to use for retrieving tool details

        Returns:
            List of dictionaries with complete tool details
        """
        try:
            # Get all available tools using the provided service
            tools_response = await tool_service.get_all_tools()
            all_tools = tools_response.tools
            logger.info(f"Retrieved {len(all_tools)} tools from tool service")

            catalog = _ToolCatalog.of(all_tools)
            detailed_tools = [
                detail
                for detail in map(catalog.detail_for, tool_identifiers)
                if detail is not None
            ]

            logger.info(
                f"Processed {len(detailed_tools)} tools with detailed information"
            )
            return detailed_tools

        except Exception as e:
            logger.error(f"Error retrieving tool details: {str(e)}")
            logger.error(f"Traceback: {traceback.format_exc()}")

            # Fall back to basic processing if tool service fails
            return [
                {
                    "name": t if isinstance(t, str) else t.get("name", "Unknown"),
                    "description": f"A tool named {t if isinstance(t, str) else t.get('name', 'Unknown')}",
                    "id": (
                        t
                        if isinstance(t, str)
                        else t.get("id", t.get("name", "Unknown"))
                    ),
                }
                for t in tool_identifiers
            ]

    @staticmethod
    async def _has_persistent_memory_backend(
        session: Any, group_context: Optional[GroupContext]
    ) -> bool:
        """Whether the group has a real (persistent) memory backend configured.

        Only Databricks Vector Search and Lakebase count — the default
        (ephemeral ChromaDB/LanceDB) backend does not persist in a deployed
        Databricks App, so when neither is configured we disable memory on
        generated agents rather than silently writing to throwaway local storage.
        """
        try:
            primary_group_id = group_context.primary_group_id if group_context else None
            if not primary_group_id:
                return False
            from src.models.memory_backend import MemoryBackendTypeEnum
            from src.services.memory.config.backend_service import MemoryBackendService

            # Memory backends are MemoryBackendService's domain.
            mem_svc = MemoryBackendService(session)
            for backend_type in (
                MemoryBackendTypeEnum.DATABRICKS,
                MemoryBackendTypeEnum.LAKEBASE,
            ):
                if await mem_svc.get_by_type(primary_group_id, backend_type):
                    return True
            return False
        except Exception as e:
            logger.warning(
                f"Memory backend check failed, assuming no persistent memory: {e}"
            )
            return False

    @staticmethod
    def build_crew_config_from_generated(
        request: "CrewStreamingRequest",
        agent_results: List[Dict[str, Any]],
        clean_tasks: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Build an executable crew config (CrewConfig dict) from the agents/tasks
        just produced by progressive generation.

        Backend mirror of the frontend ``buildCrewConfigFromGenerated`` used by
        ChatMode auto-execute only; the AgentBuilder / crew canvas never calls it.
        The builder lives in ``crew/run_config.py``.
        """
        return build_run_config(request, agent_results, clean_tasks)
