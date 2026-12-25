"""The state one Pipeline Config Generator ``_run`` gathers, threaded through its steps."""

from collections.abc import Callable
from dataclasses import dataclass, field
from types import ModuleType
from typing import Optional

from src.services.tools.pipeline_config_generator_utils.inputs import ConfigGenInputs


@dataclass
class ConfigGenRun:
    """State one ``_run`` call gathers, threaded through its extraction steps."""

    inputs: ConfigGenInputs
    gen: ModuleType
    workspace_id: str
    dataset_id: str
    token: str
    admin_token: str
    warnings: list[str] = field(default_factory=list)
    # input ("relationships", "measures") -> why its call failed for good
    failed: dict[str, str] = field(default_factory=dict)
    relationships: list[dict] = field(default_factory=list)
    measures: list[dict] = field(default_factory=list)
    admin_tables: dict = field(default_factory=dict)
    expressions: dict = field(default_factory=dict)
    admin_tables_source: Optional[str] = None
    expressions_source: Optional[str] = None
    tmdl_parts: list[dict] = field(default_factory=list)
    # Why the TMDL could not be read, when that may pass on a rerun ("" otherwise).
    tmdl_failure: str = ""
    tmdl_tried: bool = False
    scan_result: Optional[dict] = None
    sp_data_token_cache: dict[str, Optional[str]] = field(default_factory=dict)
    with_real_dax: int = 0
    dax_degraded: bool = False
    report_id: Optional[str] = None
    report_def: Optional[dict] = None
    visual_usage_index: dict = field(default_factory=dict)
    calculated_columns: dict = field(default_factory=dict)
    fiscal_calendars: dict = field(default_factory=dict)
    measure_metadata: dict = field(default_factory=dict)

    def model_complete(self) -> bool:
        """Whether both the tables and the shared expressions are known."""
        return bool(self.admin_tables and self.expressions)

    def fill_gaps(
        self,
        source: str,
        tables: Callable[[], dict],
        expressions: Callable[[], dict],
    ) -> None:
        """Fill whichever of the tables or the shared expressions is still empty from
        ``source``; a good result of an earlier source is never overwritten."""
        if not self.admin_tables:
            self.admin_tables = tables()
            if self.admin_tables:
                self.admin_tables_source = source
        if not self.expressions:
            self.expressions = expressions()
            if self.expressions:
                self.expressions_source = source
