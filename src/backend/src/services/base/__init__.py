"""The generic CRUD service every model-backed service can extend.

``BaseService`` lived in ``core/``, where it imported ``BaseRepository`` and so
made the shared layer depend on the repository layer. A service base belongs
with the services.
"""

from src.services.base.base_service import BaseService, SchemaType

__all__ = ["BaseService", "SchemaType"]
