"""The sentinel strings a translation rule returns in place of a skip reason.

A leaf module: the rules (``dax_patterns``), the sentinel reader (``translation_sentinels``) and the
context-removal rules (``context_removal``) all name these, and none of them is imported by this one.
``translation_sentinels`` documents what each sentinel stands for.
"""

SAMEPERIODLASTYEAR = "__SAMEPERIODLASTYEAR__"
WINDOW_PREFIX = "__WINDOW__:"
REMOVED_PREFIX = "__REMOVED__:"
