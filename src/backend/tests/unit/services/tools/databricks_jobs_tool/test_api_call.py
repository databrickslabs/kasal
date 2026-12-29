"""DatabricksJobsTool._make_api_call: request building, status handling and errors."""

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

from .support import JobsToolCase


class TestJobsToolApiCall(JobsToolCase):
    """_make_api_call: request building, status handling and errors."""

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_success(self, mock_session_class):
        """Test successful API call"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock response
        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={"result": "success"})
        mock_response.text = AsyncMock(return_value='{"result": "success"}')
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        # Mock session
        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        mock_session_class.return_value = mock_session

        # Run the async method
        result = asyncio.run(tool._make_api_call("GET", "/api/2.1/jobs/list"))

        self.assertEqual(result, {"result": "success"})
        mock_session.request.assert_called_once()

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_with_data(self, mock_session_class):
        """Test API call with data parameter"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock response
        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={"result": "success"})
        mock_response.text = AsyncMock(return_value='{"result": "success"}')
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        # Mock session
        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        mock_session_class.return_value = mock_session

        test_data = {"job_id": 123}

        # Run the async method
        result = asyncio.run(
            tool._make_api_call("POST", "/api/2.1/jobs/run-now", data=test_data)
        )

        self.assertEqual(result, {"result": "success"})
        # Verify data was passed
        call_args = mock_session.request.call_args
        self.assertEqual(call_args[1]["json"], test_data)

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_error(self, mock_session_class):
        """Test API call with error response"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock error response
        mock_response = AsyncMock()
        mock_response.status = 400
        mock_response.text = AsyncMock(
            return_value='{"error_code": "INVALID_REQUEST", "message": "Bad request"}'
        )
        mock_response.headers = {
            "Content-Type": "application/json"
        }  # Regular dict, not AsyncMock
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        # Mock session
        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        mock_session_class.return_value = mock_session

        # Run the async method
        with self.assertRaises(Exception) as cm:
            asyncio.run(
                tool._make_api_call("POST", "/api/2.1/jobs/run-now", {"job_id": 123})
            )

        self.assertIn("API call failed with status 400", str(cm.exception))
        self.assertIn("INVALID_REQUEST", str(cm.exception))
        self.assertIn("Bad request", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_error_invalid_json(self, mock_session_class):
        """Test API call with error response that has invalid JSON"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock error response with invalid JSON
        mock_response = AsyncMock()
        mock_response.status = 500
        mock_response.text = AsyncMock(return_value="Internal Server Error")
        mock_response.headers = {
            "Content-Type": "text/plain"
        }  # Regular dict, not AsyncMock
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        # Mock session
        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        mock_session_class.return_value = mock_session

        # Run the async method
        with self.assertRaises(Exception) as cm:
            asyncio.run(tool._make_api_call("GET", "/api/2.1/jobs/list"))

        self.assertIn("API call failed with status 500", str(cm.exception))
        self.assertIn("Internal Server Error", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_timeout(self, mock_session_class):
        """Test API call timeout"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock session that times out
        mock_session = AsyncMock()
        mock_session.request = MagicMock(side_effect=asyncio.TimeoutError())
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        mock_session_class.return_value = mock_session

        # Run the async method
        with self.assertRaises(Exception) as cm:
            asyncio.run(tool._make_api_call("GET", "/api/2.1/jobs/list", timeout=1))

        self.assertIn("API call timed out", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_get_data_as_params(self, mock_session_class):
        """GET request with data but no params — data becomes query params."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={"jobs": []})
        mock_response.text = AsyncMock(return_value='{"jobs": []}')
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        result = asyncio.run(
            tool._make_api_call("GET", "/api/2.2/jobs/list", data={"limit": 10})
        )
        self.assertEqual(result, {"jobs": []})
        # Verify the URL contains the query string
        call_args = mock_session.request.call_args
        self.assertIn("limit=10", call_args[1]["url"])

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_url_already_has_query(self, mock_session_class):
        """Query params are appended with & when URL already contains ?."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={})
        mock_response.text = AsyncMock(return_value="{}")
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        asyncio.run(
            tool._make_api_call(
                "GET", "/api/2.2/jobs/list?foo=bar", params={"limit": 5}
            )
        )
        call_args = mock_session.request.call_args
        self.assertIn("&limit=5", call_args[1]["url"])

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_401_error(self, mock_session_class):
        """401 Unauthorized response raises with auth error message."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 401
        mock_response.text = AsyncMock(return_value="Unauthorized")
        mock_response.headers = {}
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        with self.assertRaises(Exception) as cm:
            asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))
        self.assertIn("401", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_403_error(self, mock_session_class):
        """403 Forbidden response raises."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 403
        mock_response.text = AsyncMock(return_value="Forbidden")
        mock_response.headers = {}
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        with self.assertRaises(Exception) as cm:
            asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))
        self.assertIn("403", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_404_error(self, mock_session_class):
        """404 Not Found response raises."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 404
        mock_response.text = AsyncMock(return_value="Not Found")
        mock_response.headers = {}
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        with self.assertRaises(Exception) as cm:
            asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))
        self.assertIn("404", str(cm.exception))

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_make_api_call_json_parse_error(self, mock_session_class):
        """200 response with invalid JSON raises."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.text = AsyncMock(return_value="not json at all")
        mock_response.json = AsyncMock(
            side_effect=json.JSONDecodeError("Expecting value", "not json at all", 0)
        )
        mock_response.__aenter__ = AsyncMock(return_value=mock_response)
        mock_response.__aexit__ = AsyncMock(return_value=None)

        mock_session = AsyncMock()
        mock_session.request = MagicMock(return_value=mock_response)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_session_class.return_value = mock_session

        with self.assertRaisesRegex(Exception, "Invalid JSON response"):
            asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))

    def test_invalid_json_error_carries_the_body(self):
        """The body of an unparseable 200 goes into the error, as a failed
        status's body does (it used to be only in the log)."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)
        response = AsyncMock()
        response.status = 200
        response.text = AsyncMock(return_value="<html>gateway</html>")
        response.json = AsyncMock(
            side_effect=json.JSONDecodeError("Expecting value", "<html>", 0)
        )
        response.__aenter__ = AsyncMock(return_value=response)
        response.__aexit__ = AsyncMock(return_value=None)
        session = AsyncMock()
        session.request = MagicMock(return_value=response)
        session.__aenter__ = AsyncMock(return_value=session)
        session.__aexit__ = AsyncMock(return_value=None)

        with patch(
            "src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession",
            return_value=session,
        ):
            with self.assertRaisesRegex(Exception, "Raw response: <html>gateway"):
                asyncio.run(tool._make_api_call("GET", "/api/2.2/jobs/list"))

    def test_a_request_that_never_answers_is_cut_at_the_timeout(self):
        """The deadline bounds the whole call (it was aiohttp's total timeout)."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        async def never_answers(*_args, **_kwargs):
            await asyncio.sleep(60)

        with (
            patch.object(tool, "_get_auth_headers", AsyncMock(return_value={"A": "b"})),
            patch(
                "src.services.tools.databricks_jobs_tool.send_jobs_request",
                side_effect=never_answers,
            ),
        ):
            with self.assertRaisesRegex(Exception, "API call timed out after"):
                asyncio.run(tool._make_api_call("GET", "/x", timeout=0.05))
