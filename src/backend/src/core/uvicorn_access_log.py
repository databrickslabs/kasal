"""Uvicorn's own loggers, routed into Kasal's domain loggers.

``LoggerManager.initialize`` calls ``configure_uvicorn_logging`` once every
domain logger exists: uvicorn's access records go to the API log (``/api/``
paths) or the access log, and nothing uvicorn logs reaches the console.
"""

import logging
from typing import Callable


class APIRequestFilter:
    """Routes one uvicorn access record to the API logger or the access logger."""

    def __init__(
        self,
        api_logger: logging.Logger,
        access_logger: logging.Logger,
    ) -> None:
        self.api_logger = api_logger
        self.access_logger = access_logger

    def filter_and_log(self, record: logging.LogRecord) -> bool:
        """Log ``record``'s request line where it belongs; always ``False``, so
        the record itself goes no further (not to the console)."""
        client_addr = getattr(record, "client_addr", "-")
        status_code = getattr(record, "status_code", "-")
        request_line = str(getattr(record, "request_line", "-"))

        # Skip empty or placeholder requests
        if request_line == "-":
            return False

        msg = f'{client_addr} - "{request_line}" {status_code}'

        # Route API requests to the API log file
        if "/api/" in request_line:
            self.api_logger.info(msg)
        else:
            self.access_logger.info(msg)
        return False


class UvicornAccessHandler(logging.Handler):
    """Hands every uvicorn access record to ``filter_func``."""

    def __init__(self, filter_func: Callable[[logging.LogRecord], object]) -> None:
        super().__init__()
        self.filter_func = filter_func

    def emit(self, record: logging.LogRecord) -> None:
        # Process the record with our filter/router
        self.filter_func(record)


def configure_uvicorn_logging(
    api_logger: logging.Logger, access_logger: logging.Logger
) -> None:
    """Configure Uvicorn logging to redirect to our loggers."""
    # Set up Uvicorn access logging
    uvicorn_access_logger = logging.getLogger("uvicorn.access")
    uvicorn_access_logger.handlers = []
    uvicorn_access_logger.propagate = False

    # Attach our handler to Uvicorn access logger
    api_request_filter = APIRequestFilter(api_logger, access_logger)
    uvicorn_access_logger.addHandler(
        UvicornAccessHandler(api_request_filter.filter_and_log)
    )

    # Also suppress other uvicorn loggers
    for logger_name in ["uvicorn", "uvicorn.error"]:
        logger = logging.getLogger(logger_name)
        logger.handlers = []
        logger.propagate = False
