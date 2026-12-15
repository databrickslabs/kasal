"""Column kinds read from TMDL, for the calculated-column translator (``column_kinds``).

Names are invented. TMDL uses TAB indentation.
"""

from __future__ import annotations

import base64

from src.services.tools.metric_view_utils.tmdl_enrichment import (
    extract_calculated_columns_from_tmdl,
    extract_column_kinds_from_tmdl,
)


def _part(table: str, text: str) -> dict:
    return {
        "path": f"definition/tables/{table}.tmdl",
        "payload": base64.b64encode(text.encode("utf-8")).decode("ascii"),
    }


SALES = _part(
    "Sales",
    "table Sales\n"
    "\tlineageTag: t-1\n"
    "\n"
    "\tcolumn period\n"
    "\t\tdataType: int64\n"
    "\t\tlineageTag: c-1\n"
    "\n"
    "\tcolumn store\n"
    "\t\tdataType: string\n"
    "\n"
    "\tcolumn amount\n"
    "\t\tdataType: double\n"
    "\n"
    "\tcolumn sold_on\n"
    "\t\tdataType: dateTime\n"
    "\n"
    "\tcolumn period_key\n"
    "\t\tdataType: dateTime\n"
    "\t\texpression: DATE(LEFT([period], 4), RIGHT([period], 2), 1)\n"
    "\n"
    "\tmeasure 'Total Amount' = SUM(Sales[amount])\n",
)

STORES = _part(
    "Stores",
    "table Stores\n"
    "\tcolumn store\n"
    "\t\tdataType: string\n"
    "\tcolumn picture\n"
    "\t\tdataType: binary\n"
    "\tcolumn open\n"
    "\t\tdataType: boolean\n",
)


def test_plain_columns_map_to_dax_kinds_and_calculated_ones_are_left_out():
    assert extract_column_kinds_from_tmdl([SALES]) == {
        "Sales": {
            "period": "integer",
            "store": "text",
            "amount": "number",
            "sold_on": "date",
        }
    }


def test_only_the_asked_tables_and_a_type_with_no_kind_is_left_out():
    parts = [SALES, STORES, {"path": "definition/model.tmdl", "payload": ""}]
    assert extract_column_kinds_from_tmdl(parts, ["Stores"]) == {
        "Stores": {"store": "text", "open": "boolean"}
    }


def test_calculated_columns_are_parsed_as_before():
    calc = extract_calculated_columns_from_tmdl([SALES])
    assert calc == {
        "Sales": [
            {
                "name": "period_key",
                "expression": "DATE(LEFT([period], 4), RIGHT([period], 2), 1)",
                "data_type": "dateTime",
            }
        ]
    }
