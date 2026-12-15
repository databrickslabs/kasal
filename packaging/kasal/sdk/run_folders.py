"""The folders inside a run's folder that hold what a run is in the middle of, or
what a run that did not succeed left.

``<output_dir>/<run>/`` (or ``<output_dir>/<run>/<model>/``) holds the outputs of
the last run that succeeded. Two folders sit beside them, both created and
replaced by this command only (``kasal.sdk.staging``):

- ``.staging/``  what a run writes while it runs, before it is judged;
- ``.failed/``   the files of the latest run that did not succeed: its
                 ``result.json``, ``traces.jsonl`` and any partial files.

Names of runs and models cannot start with a dot (``settings.RUN_NAME``), so
neither can be taken for a run or a model.
"""

__all__ = ["FAILED_FOLDER", "STAGING_FOLDER"]

#: Where a run writes while it runs.
STAGING_FOLDER = ".staging"
#: Where a run that did not succeed leaves its files.
FAILED_FOLDER = ".failed"
