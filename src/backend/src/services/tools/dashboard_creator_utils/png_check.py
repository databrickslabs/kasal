"""Whether a PNG shows nothing: every pixel has the same colour.

Export To File answers "Succeeded" with a blank page when the report does not render in
the service (seen on a report whose viewer never left its loading state: the job ran for
about nine minutes and returned a white image). Comparing such an image says nothing about
the rebuild, so the comparison reports it instead of sending it to the model.

Read without an image library: the scanlines are inflated and looked at as filtered. In a
single-colour image every filtered scanline repeats one pixel-sized pattern after its first
pixel, and there are only a handful of different scanlines (one per filter type in use).
A page whose only content is its leftmost pixel column counts as blank too.
"""

from __future__ import annotations

import struct
import zlib

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
#: Samples per pixel by PNG colour type (8-bit, non-interlaced images only).
_SAMPLES = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}
#: More different scanlines than filter types could produce means the rows differ.
_MAX_DISTINCT_ROWS = 8


def _chunks(png: bytes) -> tuple[bytes, bytes]:
    """``(IHDR data, concatenated IDAT data)``."""
    header, data, position = b"", b"", len(_PNG_MAGIC)
    while position + 8 <= len(png):
        length, kind = struct.unpack(">I4s", png[position : position + 8])
        body = png[position + 8 : position + 8 + length]
        if kind == b"IHDR":
            header = body
        elif kind == b"IDAT":
            data += body
        position += 12 + length
    return header, data


def is_blank_png(png: bytes) -> bool:
    """True when ``png`` is a single-colour image. False for anything that cannot be
    judged (not a PNG, interlaced, another bit depth, damaged data)."""
    if not png.startswith(_PNG_MAGIC):
        return False
    header, data = _chunks(png)
    if len(header) != 13:
        return False
    width, height, depth, colour, _, _, interlace = struct.unpack(">IIBBBBB", header)
    samples = _SAMPLES.get(colour)
    if depth != 8 or interlace or samples is None or not width or not height:
        return False
    try:
        raw = zlib.decompress(data)
    except zlib.error:
        return False
    stride = 1 + width * samples
    if len(raw) != stride * height:
        return False
    rows = {raw[start : start + stride] for start in range(0, len(raw), stride)}
    if len(rows) > _MAX_DISTINCT_ROWS:
        return False
    # From the second pixel on, every pixel of a row equals the one before it in the
    # filtered bytes (the first one differs under the filters that subtract the left
    # neighbour: it has none).
    return all(row[1 + 2 * samples :] == row[1 + samples : -samples] for row in rows)
