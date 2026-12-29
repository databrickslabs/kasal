"""The steps ``uv run quickstart`` runs, one module per concern.

``scripts/quickstart.py`` is the entry point and reads as the outline:

1. ``prerequisites``  uv, Node.js (a Vite-supported version), npm, the Databricks CLI
2. ``env_file``       the local ``.env``
3. ``auth``           the Databricks CLI profile, logged in
4. ``app_binding``    (optional) an app created in the Databricks UI, and its resources
5. ``experiment``     the MLflow experiment the app traces to
6. ``lakebase_setup`` the Lakebase instance (``lakebase_api`` talks to Databricks)
7. ``summary``        what was set up, with links

``bundle_yml`` and ``bundle_lakebase`` write the results into ``databricks.yml``;
``console`` holds the terminal output and shell helpers they all use.
"""
