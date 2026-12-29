"""Helper modules for the Pipeline Config Generator tool, split by concern.

The tool class in ``pipeline_config_generator_tool`` orchestrates these; each
module here is pure (or takes its I/O dependencies as arguments) so it can be
read and tested on its own. The exception is ``extraction_chain``: the Power BI
extraction steps (API 1-4 and their fallbacks), mixed into the tool class.
"""
