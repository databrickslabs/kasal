"""Uploaded Word and text files give their text, or say why they cannot.

A .docx used to be decoded as UTF-8 with the bad bytes dropped: the upload
reported success and the index held fragments of a zip archive.
"""

import io
import zipfile

import pytest

from src.services.knowledge import file_text
from src.services.knowledge.databricks_service import DatabricksKnowledgeService
from src.services.knowledge.file_text import (
    UnreadableFileError,
    plain_text,
    word_text,
)

W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
STRICT = "http://purl.oclc.org/ooxml/wordprocessingml/main"


def _p(text):
    return f"<w:p><w:r><w:t>{text}</w:t></w:r></w:p>"


def _docx(body, namespace=W, prolog="", part="word/document.xml"):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr(
            part,
            f'<?xml version="1.0" encoding="UTF-8"?>{prolog}'
            f'<w:document xmlns:w="{namespace}" xmlns:mc="urn:mc">'
            f"<w:body>{body}</w:body></w:document>",
        )
    return buffer.getvalue()


class TestWordText:
    def test_paragraphs_are_lines(self):
        raw = _docx(_p("Quarterly report") + _p("Café sales grew 12%"))
        assert word_text("r.docx", raw) == "Quarterly report\nCafé sales grew 12%"

    def test_a_word_split_over_runs_stays_whole(self):
        body = "<w:p><w:r><w:t>Reve</w:t></w:r><w:r><w:t>nue</w:t></w:r></w:p>"
        assert word_text("r.docx", _docx(body)) == "Revenue"

    def test_table_rows_keep_their_cells_apart(self):
        def row(*cells):
            return (
                "<w:tr>" + "".join(f"<w:tc>{_p(c)}</w:tc>" for c in cells) + "</w:tr>"
            )

        raw = _docx(f"<w:tbl>{row('Region', 'Sales')}{row('North', '10')}</w:tbl>")
        assert word_text("r.docx", raw) == "Region | Sales\nNorth | 10"

    def test_formatting_deletions_and_duplicates_are_left_out(self):
        body = (
            '<w:p><w:pPr><w:tabs><w:tab w:val="left"/></w:tabs></w:pPr>'
            "<w:del><w:r><w:delText>old</w:delText></w:r></w:del>"
            "<mc:AlternateContent><mc:Choice><w:r><w:t>box</w:t></w:r></mc:Choice>"
            "<mc:Fallback><w:r><w:t>box</w:t></w:r></mc:Fallback>"
            "</mc:AlternateContent></w:p>"
        )
        assert word_text("r.docx", _docx(body)) == "box"

    def test_the_strict_format_is_read_too(self):
        assert word_text("r.docx", _docx(_p("Hello"), namespace=STRICT)) == "Hello"

    def test_the_old_format_says_how_to_convert_it(self):
        with pytest.raises(UnreadableFileError, match="save it as .docx"):
            word_text("old.doc", b"\xd0\xcf\x11\xe0" + b"\0" * 100)

    @pytest.mark.parametrize(
        "raw",
        [
            b"\xd0\xcf\x11\xe0 encrypted",
            b"PK\x03\x04 cut off",
            _docx(_p("x"), part="ppt/presentation.xml"),
            _docx("<w:p>"),
            _docx("<w:p/>"),
        ],
    )
    def test_a_file_that_cannot_be_read_is_an_error(self, raw):
        with pytest.raises(UnreadableFileError):
            word_text("r.docx", raw)

    def test_entities_are_refused(self):
        bomb = '<!DOCTYPE d [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;">]>'
        with pytest.raises(UnreadableFileError, match="not a valid Word document"):
            word_text("r.docx", _docx(_p("&b;"), prolog=bomb))

    def test_an_archive_that_unpacks_to_too_much_is_refused(self, monkeypatch):
        monkeypatch.setattr(file_text, "MAX_UNPACKED_BYTES", 1_000)
        with pytest.raises(UnreadableFileError, match="too much text"):
            word_text("r.docx", _docx(_p("a" * 5_000)))

    def test_deep_nesting_is_an_error_not_a_crash(self):
        with pytest.raises(UnreadableFileError):
            word_text("r.docx", _docx("<w:x>" * 5_000 + _p("a") + "</w:x>" * 5_000))


class TestPlainText:
    def test_the_encodings_people_upload(self):
        assert plain_text("a.csv", "é;ü".encode()) == "é;ü"
        assert plain_text("a.csv", "é;ü".encode("utf-8-sig")) == "é;ü"
        assert plain_text("a.csv", "é;ü".encode("utf-16")) == "é;ü"
        # Its letters used to be dropped, leaving ";".
        assert plain_text("a.csv", "é;ü".encode("cp1252")) == "é;ü"

    def test_a_binary_file_is_refused(self):
        with pytest.raises(UnreadableFileError, match="not a text file"):
            plain_text("photo.png", b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR")


class TestTheUploadUsesThem:
    @pytest.fixture
    def extract(self):
        service = DatabricksKnowledgeService.__new__(DatabricksKnowledgeService)
        return service._extract_text_content

    def test_a_word_file(self, extract):
        result = extract("Report.DOCX", _docx(_p("Hello")))
        assert result == {"status": "success", "content": "Hello"}

    def test_a_refusal_is_reported(self, extract):
        result = extract("old.doc", b"\xd0\xcf\x11\xe0")
        assert result["status"] == "error"
        assert ".docx" in result["message"]

    def test_text(self, extract):
        assert extract("n.md", b"# Hi") == {"status": "success", "content": "# Hi"}
        assert extract("n.md", "# Hi") == {"status": "success", "content": "# Hi"}
