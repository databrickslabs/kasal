"""The logger every module of the Jobs tool writes to.

The subprocess bootstrap wires this logger name to the run's log file and turns
its DEBUG level on. Modules of the tool log under it, rather than under their
own names, so their lines reach that same file.
"""

from __future__ import annotations

import logging

logger = logging.getLogger("src.services.tools.databricks_jobs_tool")
