"""
Pydantic schemas for execution logs.

This module defines schemas used for structuring and validating
API messages related to execution logs.
"""

from typing import List

from pydantic import BaseModel, Field


class ExecutionLogResponse(BaseModel):
    """Schema for execution log responses."""

    content: str = Field(..., description="Content of the log message")
    timestamp: str = Field(
        ..., description="ISO-formatted timestamp when the log was created"
    )


class ExecutionLogsResponse(BaseModel):
    """Schema for a collection of execution logs."""

    logs: List[ExecutionLogResponse] = Field(..., description="List of execution logs")
