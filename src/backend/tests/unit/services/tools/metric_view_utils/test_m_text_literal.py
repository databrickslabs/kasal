"""Power Query M text-literal escapes are decoded once, wherever a literal is read.

All names are invented. The escapes are those of the Power Query M language specification
(text literals): ``""``, ``#(cr)``, ``#(lf)``, ``#(tab)``, ``#(#)``, ``#(XXXX)``,
``#(XXXXXXXX)`` and comma lists such as ``#(cr,lf)``.
"""

import pytest

from src.services.tools.metric_view_utils.m_native_sql import native_sql_with_parameters
from src.services.tools.metric_view_utils.m_text_literal import (
    decode_m_escapes,
    decode_m_text,
)
from src.services.tools.metric_view_utils.mquery_handoff import _literal_native_query
from src.services.tools.metric_view_utils.mquery_let_evaluator import (
    extract_parameter_defaults,
    resolve_via_let_evaluation,
)
from src.services.tools.metric_view_utils.mquery_parser import (
    MQueryParser,
    extract_native_query_sql,
)
from src.services.tools.metric_view_utils.source_artifacts import _native_base
from src.services.tools.metric_view_utils.utils import spark_sql_compat

REPRO = 'let v = Value.NativeQuery(Source, "select a,#(lf) b from cat.sch.t") in v'


class TestDecodeMText:
    @pytest.mark.parametrize(
        ("body", "text"),
        [
            ("a#(lf)b", "a\nb"),
            ("a#(cr)b", "a\rb"),
            ("a#(tab)b", "a\tb"),
            ("a#(cr,lf)b", "a\r\nb"),
            ("a#(cr,lf,tab)b", "a\r\n\tb"),
            ("a#(#)b", "a#b"),
            ("#(0041)#(00e9)", "Aé"),
            ("#(0001F600)", "\U0001f600"),
            ("#(000D,000A)", "\r\n"),
            ('say ""hi""', 'say "hi"'),
            ("plain", "plain"),
            ("", ""),
        ],
    )
    def test_each_escape_of_the_specification(self, body, text):
        assert decode_m_text(body) == text

    def test_an_escaped_hash_does_not_start_an_escape(self):
        # "#(#)(lf)" is the six characters "#(lf)", not a line break.
        assert decode_m_text("#(#)(lf)") == "#(lf)"

    def test_a_sequence_the_specification_does_not_define_is_left_as_written(self):
        assert decode_m_text("#(foo) #(12) #(lf") == "#(foo) #(12) #(lf"

    def test_a_code_point_that_does_not_exist_is_left_as_written(self):
        assert decode_m_text("#(FFFFFFFF)") == "#(FFFFFFFF)"

    def test_a_hash_that_is_no_escape_stays(self):
        assert decode_m_text("#temp, col#1") == "#temp, col#1"

    def test_escapes_only_leaves_quotes_alone(self):
        assert decode_m_escapes('a#(lf)""b""') == 'a\n""b""'


class TestEveryReaderDecodes:
    def test_the_reproduction_reaches_the_source_view_without_escapes(self):
        sql = _native_base(REPRO, "cat.sch.t")
        assert sql == "select a,\n b from cat.sch.t"

    def test_sql_assembled_from_literals_and_parameters(self):
        m = (
            'Value.NativeQuery(Source, "select a,#(lf) b#(tab)from cat.sch.t '
            "where k = '\" & Kind & \"'#(cr,lf)and n = 'x#(#)y'\")"
        )
        sql, assumed = native_sql_with_parameters(m, {"Kind": "A"})
        assert sql == (
            "select a,\n b\tfrom cat.sch.t where k = 'A'\r\nand n = 'x#y'"
        )
        assert assumed == []

    def test_the_plain_literal_reader(self):
        assert extract_native_query_sql(REPRO) == "select a,\n b from cat.sch.t"
        m = 'Value.NativeQuery(Source, "select ""a""#(cr,lf)from cat.sch.t#(0020)")'
        assert extract_native_query_sql(m) == 'select "a"\r\nfrom cat.sch.t'

    def test_the_join_source_reader_sees_whitespace(self):
        sql = _literal_native_query(
            'Value.NativeQuery(Source, "select *#(cr,lf)from cat.sch.t")'
        )
        assert sql is not None and "#(" not in sql
        assert sql.split() == ["select", "*", "from", "cat.sch.t"]

    def test_the_let_evaluator_decodes_literals_and_parameter_values(self):
        m = (
            'let Tbl = "cat.sch.t", '
            'v = Value.NativeQuery(Source, "select a,#(lf) b from " & Tbl & Tail) in v'
        )
        expressions = {
            "Tail": '"#(lf)where k = 1" meta [IsParameterQuery=true, Type="Text"]'
        }
        sql = resolve_via_let_evaluation(m, extract_parameter_defaults(expressions))
        assert sql == "select a,\n b from cat.sch.t\nwhere k = 1"

    def test_stored_sql_that_still_carries_escapes(self):
        sql = "select a,#(cr,lf) b,#(tab)c from cat.sch.t"
        assert "#(" not in spark_sql_compat(sql)
        info = MQueryParser()._parse_sql("t", sql)
        assert "#(" not in (info.full_sql or "") and info.source_table == "cat.sch.t"
