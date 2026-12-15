"""``dim_columns`` keep a column's leading underscore (``_rescued_data``).

The config generator snake-cases the dimension columns it lists. ``_rescued_data`` (Auto
Loader) became ``rescued_data``, a column no table has: in read mode without the
reconciliation loop nothing maps it back, and every metric view joining the dimension failed
on deploy with FIELD_NOT_FOUND."""

from src.services.powerbi import pipeline_config as gc


def _admin(*names: str, hidden: tuple[str, ...] = ()) -> dict:
    return {
        "Dim_Company": {
            "columns": [{"name": n, "isHidden": n in hidden} for n in names]
        }
    }


def test_leading_underscore_is_kept():
    cols = gc._get_dim_columns("Dim_Company", _admin("comp_code", "_rescued_data"))
    assert cols == ["comp_code", "_rescued_data"]


def test_other_names_are_snake_cased_as_before():
    cols = gc._get_dim_columns("Dim_Company", _admin("MonthName", "Plant Name"))
    assert cols == ["month_name", "plant_name"]


def test_hidden_columns_still_left_out():
    cols = gc._get_dim_columns(
        "Dim_Company", _admin("_rescued_data", "comp_code", hidden=("_rescued_data",))
    )
    assert cols == ["comp_code"]
