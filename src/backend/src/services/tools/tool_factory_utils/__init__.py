"""Pure helpers behind ``ToolFactory._create_tool_impl``.

The factory keeps the credential plumbing (OBO token, group, PAT, workspace
host), which needs the factory's services and event-loop bridges; these modules
shape a tool's configuration and log what it was built with:

- ``execution_inputs``: a run's inputs, and ``{placeholder}`` resolution in a config
- ``config_aliases``: a key a task may spell two ways (``spaceId`` / ``space_id``)
- ``search_builders``: the Perplexity and Serper keyword arguments
- ``powerbi_builders``: the Power BI tools, and the override check logged for them
"""
