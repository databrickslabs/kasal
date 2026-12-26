"""Pure helpers behind ``PowerBIReportReferencesTool``.

The tool keeps the configuration, the Fabric calls and the run; these modules
parse a report definition and format what it references:

- ``pages``: report info, pages and their URLs
- ``visuals``: the visuals of each page
- ``references``: the measures, tables and columns each visual reads
- ``cross_reference``: which pages use each measure and table
- ``multi_output``: Markdown, JSON and matrix output (one report goes through it too)
"""
