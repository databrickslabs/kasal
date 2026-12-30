"""The text of an uploaded Word or plain-text file, for the knowledge store.

A Word file used to be decoded as if it were plain text: the upload reported
success and the search index held fragments of a zip archive. A file these
functions cannot read raises ``UnreadableFileError``, whose message is shown to
the person who uploaded it.
"""

import codecs
import io
import zipfile
import zlib
from xml.etree import ElementTree

#: The most a document's text part may unpack to. A small archive can hold
#: gigabytes, and the text of a very long book is under 50 MB of XML.
MAX_UNPACKED_BYTES = 100 * 1024 * 1024

_DOCUMENT_PART = "word/document.xml"

#: Not text: formatting, and the copy of a text box kept for old Word versions.
_SKIPPED = {"pPr", "rPr", "tblPr", "tblGrid", "trPr", "tcPr", "sectPr", "Fallback"}

_CELL_END = " | "

#: What reading a damaged, encrypted or non-Word archive raises.
_ARCHIVE_ERRORS = (
    zipfile.BadZipFile,
    zlib.error,
    KeyError,
    RuntimeError,
    OSError,
    EOFError,
)


class UnreadableFileError(ValueError):
    """The file's text could not be read; the message says what to do about it."""


def word_text(filename: str, raw: bytes) -> str:
    """The text of a Word document: paragraphs on lines, table rows as ``a | b``."""
    if not raw.startswith(b"PK"):
        if filename.lower().endswith(".doc"):
            raise UnreadableFileError(
                f"'{filename}' is in the old Word format (.doc), which cannot be "
                "read. Open it in Word, save it as .docx and upload that file."
            )
        raise UnreadableFileError(
            f"'{filename}' is not a readable .docx file. It may be damaged or "
            "protected with a password."
        )
    try:
        text = _node_text(_document_body(filename, raw)).strip()
    except RecursionError as err:
        raise UnreadableFileError(
            f"'{filename}' is nested too deeply to read."
        ) from err
    if not text:
        raise UnreadableFileError(
            f"No text found in '{filename}'. It may hold only images."
        )
    return text


def _document_body(filename: str, raw: bytes) -> ElementTree.Element:
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            with archive.open(_DOCUMENT_PART) as part:
                xml = part.read(MAX_UNPACKED_BYTES + 1)
    except _ARCHIVE_ERRORS as err:
        raise UnreadableFileError(
            f"'{filename}' is not a readable Word document: {err}"
        ) from err
    if len(xml) > MAX_UNPACKED_BYTES:
        raise UnreadableFileError(f"'{filename}' holds too much text to read.")
    # Word writes UTF-8 and no DTD, and entities declared in a DTD can expand to
    # gigabytes. A NUL means UTF-16, where the search for the DTD would miss it.
    if b"<!DOCTYPE" in xml or b"\0" in xml:
        raise UnreadableFileError(f"'{filename}' is not a valid Word document.")
    try:
        return ElementTree.fromstring(xml)
    except ElementTree.ParseError as err:
        raise UnreadableFileError(
            f"'{filename}' is damaged and cannot be read: {err}"
        ) from err


def _node_text(node: ElementTree.Element) -> str:
    # By local name: the "strict" variant of the format has another namespace.
    name = node.tag.rpartition("}")[2]
    if name in _SKIPPED:
        return ""
    if name == "t":
        return node.text or ""
    if name == "tab":
        return "\t"
    if name in ("br", "cr"):
        return "\n"
    inner = "".join(_node_text(child) for child in node)
    if name == "p":
        return f"{inner}\n"
    if name == "tc":
        return " ".join(inner.split()) + _CELL_END
    if name == "tr":
        return inner.removesuffix(_CELL_END) + "\n"
    return inner


def plain_text(filename: str, raw: bytes) -> str:
    """``raw`` as text: UTF-8, UTF-16 with its mark, else the Windows encoding.

    Bytes that are not UTF-8 used to be dropped, which took the accented letters
    out of every CSV saved by Excel on Windows.
    """
    try:
        if raw.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
            return raw.decode("utf-16")
        if b"\0" not in raw:
            return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        if b"\0" not in raw:
            return raw.decode("cp1252", errors="replace")
    raise UnreadableFileError(
        f"'{filename}' is not a text file, and its format is not supported. Upload "
        "a PDF, Word (.docx), Excel, CSV, JSON, Markdown, HTML or text file."
    )
