"""Pure helpers behind the Power BI Hierarchies tool (``powerbi_hierarchies_tool``).

The tool class fetches the semantic model's TMDL from the Fabric API; these modules
own the rest: the shapes (``models``), reading hierarchies out of a table's TMDL
(``tmdl``), the Unity Catalog SQL (``dimension_sql``) and the report (``report``).
"""
