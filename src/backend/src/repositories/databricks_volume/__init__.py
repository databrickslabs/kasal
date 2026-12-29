"""Concerns behind ``DatabricksVolumeRepository``.

The class stays in ``src.repositories.databricks_volume_repository``, the path
that callers and tests import and patch. These modules hold the pieces it
delegates to: where a volume and its files live (``location``), how an SDK error
or listing entry becomes the result dict the repository returns
(``sdk_results``), and the bytes behind a download response (``download_bytes``).
None of those touches the network. ``rest_api`` holds the Files REST API
fallback the repository inherits; the SDK calls and the PAT retry stay in the
repository.
"""
