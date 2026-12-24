"""The token of a tokenized DAX expression, shared by the parser and the SQL transpiler.

A leaf module: ``dax_parser`` builds these tokens and ``dax_to_sql`` reads them, so the token
lives here and neither of them has to import the other to name it.
"""

import json
from dataclasses import asdict, dataclass
from typing import Dict, Union


@dataclass
class DaxToken:
    """
    Represents a single token in a DAX expression.

    Attributes:
        type: Token type (operator, column, function, etc.)
        value: Token value
        group: Group number for nested expressions
        parent_group: Parent group number
        sequence: Position in token sequence
        group_type: Type of group (comparison, function, etc.)
    """

    type: str
    value: str
    group: int = 0
    parent_group: int = 0
    sequence: int = 0
    group_type: str = ""

    def to_dict(self) -> Dict[str, Union[str, int]]:
        """Convert to dictionary for serialization."""
        return asdict(self)

    def to_json(self) -> str:
        """Convert to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Dict[str, Union[str, int]]) -> "DaxToken":
        """Create token from dictionary."""
        return cls(
            type=str(data["type"]),
            value=str(data["value"]),
            group=int(data.get("group", 0)),
            parent_group=int(data.get("parent_group", 0)),
            sequence=int(data.get("sequence", 0)),
            group_type=str(data.get("group_type", "")),
        )
