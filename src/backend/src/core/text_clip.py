"""Shorten text that goes to a model or a checker, and say that it was shortened.

A bare ``text[:n]`` hands the reader a document that looks complete. A crew then
writes a report from half its research, and a reviewer fails an answer for a
section it was never shown. ``clip`` leaves a notice where the cut is, so the
reader knows the text goes on.
"""

from collections.abc import Sequence


def clip(text: str, limit: int) -> str:
    """``text``, or its first ``limit`` characters and a notice naming both sizes."""
    if len(text) <= limit:
        return text
    return (
        f"{text[:limit]}\n\n[Shortened: these are the first {limit:,} of "
        f"{len(text):,} characters. The rest exists but is not shown here.]"
    )


def overlapping_parts(text: str, size: int, overlap: int) -> list[str]:
    """All of ``text`` in parts of at most ``size`` characters.

    Each part starts with the last ``overlap`` characters of the one before it, so
    a sentence on a boundary is whole in one of them. For a check that must see
    everything but cannot take it in one call.
    """
    step = size - overlap
    last_start = max(len(text) - overlap, 1)
    return [text[start : start + size] for start in range(0, last_start, step)]


def fair_shares(sizes: Sequence[int], total: int) -> list[int]:
    """How much of ``total`` each text may use, in the order given.

    A text smaller than an equal share keeps its whole size, and what it leaves
    over goes to the larger ones: one long output is not cut to make room for a
    short one that does not need it.
    """
    shares = [0] * len(sizes)
    left = max(total, 0)
    waiting = sorted(range(len(sizes)), key=lambda index: sizes[index])
    while waiting:
        index = waiting.pop(0)
        shares[index] = min(sizes[index], left // (len(waiting) + 1))
        left -= shares[index]
    return shares
