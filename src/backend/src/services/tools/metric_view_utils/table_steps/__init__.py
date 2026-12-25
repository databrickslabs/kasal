"""The steps of the per-table translation pipeline (``table_processor.process_table``).

Each module is one step or one concern of that pipeline: ``context`` holds the run context
and the per-table working state, ``measure_routing`` is Step 5, ``measure_fixups`` the
window and override fix-ups around the LLM, ``llm_context`` and ``llm_batch`` the LLM
fallback, ``switch_decomposition`` Step 6, ``join_autoadd`` Step 6c, ``source_filters`` and
``source_sql`` the view's source, ``pivot_filters`` and ``union_embed`` the fact-join
rewrites, and ``spec_assembly`` the comment and the usage counts.
"""
