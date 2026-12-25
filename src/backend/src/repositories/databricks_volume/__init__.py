"""Concerns behind ``DatabricksVolumeRepository``.

The class stays in ``src.repositories.databricks_volume_repository``, the path
that callers and tests import and patch. These modules hold the pure pieces it
delegates to: where a volume and its files live (``location``), and how an SDK
error or listing entry becomes the result dict the repository returns
(``sdk_results``). Neither touches the network; the SDK calls, the PAT retry and
the REST fallback stay in the repository.
"""
