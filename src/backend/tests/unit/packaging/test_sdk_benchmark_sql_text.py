"""The SDK's statement composer: names quote only when they must, text is never a raw str.

The statements the benchmark sends to a warehouse are built from parts. A plain
name comes out exactly as it always did; a name from a file or a command line
that is not plain comes out quoted, so it cannot end the statement early.
"""

import pytest

from kasal.sdk.benchmark.powerbi_publish import PublishError, _table
from kasal.sdk.benchmark.reference import view_query
from kasal.sdk.benchmark.sql_text import Name, Text, compose, join


class CapturingSql:
    """Records each statement and answers every one with no rows."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    def rows(self, statement: str) -> list[dict[str, str | None]]:
        self.statements.append(statement)
        return []


def test_a_plain_name_is_written_bare() -> None:
    assert Name("main", "sales", "fact_orders").render() == "main.sales.fact_orders"


def test_a_name_that_is_not_plain_is_backtick_quoted() -> None:
    assert Name("Order Count").render() == "`Order Count`"
    assert Name("a;DROP").render() == "`a;DROP`"


def test_a_backtick_inside_a_name_is_doubled() -> None:
    assert Name("we`ird").render() == "`we``ird`"


def test_quote_true_always_quotes_a_plain_name() -> None:
    assert Name("order_count", quote=True).render() == "`order_count`"
    assert Name("main", "sales", quote=True).render() == "`main`.`sales`"


def test_an_empty_or_nul_name_is_refused() -> None:
    with pytest.raises(ValueError):
        Name("")
    with pytest.raises(ValueError):
        Name("a\x00b")
    with pytest.raises(ValueError):
        Name()


def test_compose_fills_every_field_and_keeps_text_as_written() -> None:
    statement = compose(
        "SELECT {columns} FROM {source} WHERE x = '{{literal}}'",
        columns=join(Name(c) for c in ["a", "b c"]),
        source=Name("main", "sales", "t"),
    )
    assert statement.render() == (
        "SELECT a, `b c` FROM main.sales.t WHERE x = '{literal}'"
    )


def test_compose_refuses_a_plain_string_part() -> None:
    with pytest.raises(TypeError, match="not a Fragment"):
        compose("SELECT {columns} FROM t", columns="a, b")


def test_compose_refuses_a_missing_part() -> None:
    with pytest.raises(KeyError):
        compose("SELECT {columns} FROM t")


def test_text_refuses_a_non_string() -> None:
    with pytest.raises(TypeError):
        Text(42)  # type: ignore[arg-type]


def test_join_separates_rendered_parts() -> None:
    assert join([Name("a"), Name("b c")], " | ").render() == "a | `b c`"


def test_view_query_quotes_a_dimension_that_is_not_plain() -> None:
    statement = view_query("main.sales.fact", "order_count", ["Ship Mode", "month"])
    assert statement == (
        "SELECT CAST(`Ship Mode` AS STRING) AS `Ship Mode`, "
        "CAST(month AS STRING) AS month, "
        "CAST(MEASURE(`order_count`) AS DOUBLE) AS value "
        "FROM `main`.`sales`.`fact` GROUP BY `Ship Mode`, month"
    )


def test_a_source_table_column_with_a_backtick_cannot_break_the_select() -> None:
    class Columns(CapturingSql):
        def rows(self, statement: str) -> list[dict[str, str | None]]:
            self.statements.append(statement)
            if statement.startswith("DESCRIBE"):
                return [
                    {"col_name": "evil`name", "data_type": "string"},
                    {"col_name": "id", "data_type": "int"},
                ]
            return []

    executor = Columns()
    _table(executor, "T", Name("main", "kasal_benchmark_src", quote=None))
    select = executor.statements[1]
    assert select == (
        "SELECT `evil``name`, `id` FROM main.kasal_benchmark_src "
        "ORDER BY `evil``name`"
    )


def test_a_source_schema_that_is_not_plain_is_quoted_in_every_statement() -> None:
    executor = CapturingSql()
    source = Name("main", "my schema", "kasal_benchmark_t")
    with pytest.raises(PublishError, match="has no columns"):
        _table(executor, "T", source)
    assert executor.statements == ["DESCRIBE TABLE main.`my schema`.kasal_benchmark_t"]
