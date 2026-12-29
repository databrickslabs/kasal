"""Uvicorn's own loggers, routed into Kasal's domain loggers.

``LoggerManager.initialize`` calls ``configure_uvicorn_logging`` once every
domain logger exists: uvicorn's access records go to the API log (``/api/``
paths) or the access log, and nothing uvicorn logs reaches the console.
"""

import logging
from typing import Callable, Optional

#: How many arguments uvicorn's access call passes: ``logger.info('%s - "%s %s
#: HTTP/%s" %d', client_addr, method, path, http_version, status)`` in both
#: ``protocols/http/h11_impl.py`` and ``httptools_impl.py``.
_UVICORN_ACCESS_ARGS = 5


def request_path(record: logging.LogRecord) -> Optional[str]:
    """The request path of a uvicorn access record; None for any other record.

    uvicorn hands the request over as the record's ``args``. Its
    ``AccessFormatter`` adds ``request_line`` and ``client_addr`` attributes, but
    only to a COPY it formats, so a handler never sees them on the record.
    """
    args = record.args
    if isinstance(args, tuple) and len(args) == _UVICORN_ACCESS_ARGS:
        return str(args[2])
    return None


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
        the record itself goes no further (not to the console).

        A record that is not a request line is dropped, as it always was.
        """
        path = request_path(record)
        if path is None:
            return False
        # uvicorn's own message: 'client - "METHOD /path HTTP/1.1" status'.
        line = record.getMessage()
        target = self.api_logger if "/api/" in path else self.access_logger
        target.info(line)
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
