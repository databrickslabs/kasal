"""The application's global exception handlers.

Routers raise the domain errors from ``src.core.exceptions``; these handlers turn
them, and the few library errors that reach the top, into HTTP responses. No
exception text of an unexpected error reaches the client.
"""

import logging

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.exc import IntegrityError as SAIntegrityError

from src.core.exceptions import KasalError

logger = logging.getLogger(__name__)


async def kasal_error_handler(request: Request, exc: KasalError) -> JSONResponse:
    # A 4xx is the client's mistake answered as designed (a 404 for a gone
    # run, a 422 for a bad reference): a WARNING, not an ERROR that pages.
    level = logging.ERROR if exc.status_code >= 500 else logging.WARNING
    logger.log(level, "KasalError [%s]: %s", exc.status_code, exc.detail)
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
        headers=exc.headers,
    )


async def value_error_handler(request: Request, exc: ValueError) -> JSONResponse:
    logger.warning("ValueError: %s", exc)
    return JSONResponse(status_code=400, content={"detail": str(exc)})


async def pydantic_validation_handler(
    request: Request, exc: PydanticValidationError
) -> JSONResponse:
    logger.warning("ValidationError: %s", exc)
    return JSONResponse(status_code=422, content={"detail": exc.errors()})


async def integrity_error_handler(
    request: Request, exc: SAIntegrityError
) -> JSONResponse:
    logger.warning("IntegrityError: %s", exc)
    return JSONResponse(
        status_code=409, content={"detail": "Database integrity conflict"}
    )


async def generic_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Unhandled exception: %s", exc, exc_info=True)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


def install_exception_handlers(app: FastAPI) -> None:
    """Register every handler above on ``app``."""
    app.exception_handler(KasalError)(kasal_error_handler)
    app.exception_handler(ValueError)(value_error_handler)
    app.exception_handler(PydanticValidationError)(pydantic_validation_handler)
    app.exception_handler(SAIntegrityError)(integrity_error_handler)
    app.exception_handler(Exception)(generic_error_handler)
