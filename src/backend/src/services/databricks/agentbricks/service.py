"""
AgentBricks Service Layer

Business logic layer for AgentBricks operations.
Coordinates between router and repository layers.
"""

import asyncio
import logging
from typing import List, Optional

from src.repositories.agentbricks_repository import AgentBricksRepository
from src.schemas.agentbricks import (
    AgentBricksAuthConfig,
    AgentBricksEndpoint,
    AgentBricksEndpointsRequest,
    AgentBricksEndpointsResponse,
    AgentBricksExecutionRequest,
    AgentBricksExecutionResponse,
    AgentBricksMessage,
    AgentBricksQueryRequest,
    AgentBricksQueryResponse,
    AgentBricksQueryStatus,
)

logger = logging.getLogger(__name__)


class AgentBricksService:
    """
    Service layer for AgentBricks operations.
    Handles business logic and coordination.
    """

    def __init__(self, auth_config: Optional[AgentBricksAuthConfig] = None):
        """
        Initialize AgentBricks Service.

        Args:
            auth_config: Optional authentication configuration
        """
        self.auth_config = auth_config
        self.repository = AgentBricksRepository(auth_config)

    async def get_endpoints(
        self, request: Optional[AgentBricksEndpointsRequest] = None
    ) -> AgentBricksEndpointsResponse:
        """
        Get available AgentBricks endpoints with optional filtering.

        Args:
            request: Optional request with search and filter parameters

        Returns:
            AgentBricksEndpointsResponse containing list of endpoints
        """
        try:
            # Use default request if none provided
            if request is None:
                request = AgentBricksEndpointsRequest()

            logger.info(
                f"Fetching AgentBricks endpoints (search: {request.search_query}, "
                f"ready_only: {request.ready_only})"
            )

            # Call repository
            endpoints_response = await self.repository.get_endpoints(request)

            logger.info(
                f"Retrieved {len(endpoints_response.endpoints)} AgentBricks endpoints"
            )
            return endpoints_response

        except Exception as e:
            logger.error(f"Error in get_endpoints service: {e}")
            # Return empty response on error
            return AgentBricksEndpointsResponse(endpoints=[])

    async def get_endpoint_by_name(
        self, endpoint_name: str
    ) -> Optional[AgentBricksEndpoint]:
        """
        Get a specific AgentBricks endpoint by name.

        Args:
            endpoint_name: The endpoint name

        Returns:
            AgentBricksEndpoint object or None if not found
        """
        try:
            logger.info(f"Fetching endpoint: {endpoint_name}")

            # Search for specific endpoint
            request = AgentBricksEndpointsRequest(
                search_query=endpoint_name,
                ready_only=False,  # Include all states for specific lookup
            )
            response = await self.repository.get_endpoints(request)

            # Find exact match
            for endpoint in response.endpoints:
                if endpoint.name == endpoint_name:
                    logger.info(f"Found endpoint: {endpoint.name}")
                    return endpoint

            logger.warning(f"Endpoint not found: {endpoint_name}")
            return None

        except Exception as e:
            logger.error(f"Error getting endpoint by name: {e}")
            return None

    async def query_endpoint(
        self,
        endpoint_name: str,
        messages: List[AgentBricksMessage],
        custom_inputs: Optional[dict] = None,
        return_trace: bool = False,
    ) -> AgentBricksQueryResponse:
        """
        Query an AgentBricks endpoint with messages.

        Args:
            endpoint_name: The endpoint name
            messages: List of messages (conversation history)
            custom_inputs: Optional custom inputs for the agent
            return_trace: Whether to return execution trace

        Returns:
            AgentBricksQueryResponse with the result
        """
        try:
            logger.info(f"Querying AgentBricks endpoint: {endpoint_name}")

            request = AgentBricksQueryRequest(
                endpoint_name=endpoint_name,
                messages=messages,
                custom_inputs=custom_inputs,
                return_trace=return_trace,
            )

            response = await self.repository.query_endpoint(request)

            if response.status == AgentBricksQueryStatus.SUCCESS:
                logger.info(f"Query executed successfully on {endpoint_name}")
            else:
                logger.error(f"Query failed on {endpoint_name}: {response.error}")

            return response

        except Exception as e:
            logger.error(f"Error querying endpoint: {e}")
            return AgentBricksQueryResponse(
                response="", status=AgentBricksQueryStatus.FAILED, error=str(e)
            )

    async def execute_query(
        self, execution_request: AgentBricksExecutionRequest
    ) -> AgentBricksExecutionResponse:
        """
        Execute a simplified query to an AgentBricks endpoint.

        The request's ``timeout`` (default 120 seconds) bounds the call.

        Args:
            execution_request: endpoint, question, optional custom inputs and trace flag

        Returns:
            AgentBricksExecutionResponse with the result
        """
        endpoint_name = execution_request.endpoint_name
        timeout = execution_request.timeout or 120
        try:
            logger.info(
                f"Executing query on {endpoint_name}: {execution_request.question[:50]}..."
            )

            async with asyncio.timeout(timeout):
                response = await self.repository.execute_query(execution_request)

            if response.status == AgentBricksQueryStatus.SUCCESS:
                logger.info(f"Query executed successfully on {endpoint_name}")
            else:
                logger.error(f"Query failed on {endpoint_name}: {response.error}")

            return response

        except TimeoutError:
            logger.warning(
                "Query on %s timed out after %s seconds", endpoint_name, timeout
            )
            return AgentBricksExecutionResponse(
                endpoint_name=endpoint_name,
                status=AgentBricksQueryStatus.FAILED,
                error=f"Query timed out after {timeout} seconds",
            )

        except Exception as e:
            logger.error(f"Error executing query: {e}")
            return AgentBricksExecutionResponse(
                endpoint_name=endpoint_name,
                status=AgentBricksQueryStatus.FAILED,
                error=str(e),
            )
