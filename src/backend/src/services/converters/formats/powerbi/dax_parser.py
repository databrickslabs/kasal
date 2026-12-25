"""
DAX Parser - Token-based DAX Expression Parsing

Provides comprehensive DAX expression parsing with tokenization,
signature generation, and expression analysis.

This module handles:
- Tokenization of DAX expressions into structured tokens
- Signature generation for pattern matching
- Basic extraction (source tables, aggregations, filters)
- Advanced parsing for transpilation support
"""

import logging
import re
from typing import Any, Dict, List, Optional, Tuple

from .dax_to_sql import DaxToSqlTranspiler
from .dax_token import DaxToken

logger = logging.getLogger(__name__)

# Reserved words and functions the tokenizer reads as ``function`` tokens.
_FUNCTIONS = frozenset(
    {
        "SUM",
        "AVERAGE",
        "COUNT",
        "COUNTA",
        "DISTINCTCOUNT",
        "DISTINCTCOUNTNOBLANK",
        "MIN",
        "MAX",
        "CALCULATE",
        "FILTER",
        "ALL",
        "ALLEXCEPT",
        "DIVIDE",
        "IF",
        "SWITCH",
        "AND",
        "OR",
        "NOT",
        "TRUE",
        "FALSE",
        "BLANK",
        "FIRSTDATE",
        "LASTDATE",
        "YEAR",
        "MONTH",
        "DAY",
        "EOMONTH",
        "DATEDIFF",
        "DATEADD",
        "CONCATENATE",
        "FORMAT",
        "PERCENTILE.INC",
        "PERCENTILE.EXC",
        "STDEV.P",
        "STDEV.S",
        "KEEPFILTERS",
        "ALLSELECTED",
        "ISINSCOPE",
        "PATHCONTAINS",
        "CALCULATETABLE",
        "GENERATE",
        "REMOVEFILTERS",
        "SUMX",
        "AVERAGEX",
        "COUNTX",
        "COUNTAX",
        "MINX",
        "MAXX",
    }
)

_OPERATORS = frozenset(
    {
        "==",
        "!=",
        "<=",
        ">=",
        "<>",
        "<",
        ">",
        "=",
        "+",
        "-",
        "*",
        "/",
        "&&",
        "||",
        "&",
    }
)

# Words that are an interval argument in a DATEDIFF call, and a function elsewhere.
_INTERVAL_WORDS = frozenset(
    {"DAY", "MONTH", "YEAR", "QUARTER", "WEEK", "HOUR", "MINUTE", "SECOND"}
)

# Token types written in a signature: as lower case, as is, or as a numbered placeholder.
_LOWERED_TYPES = ("function", "operator", "comma")
_PAREN_TYPES = ("open_paren", "close_paren")
_VALUE_TYPES = ("table", "column", "measure", "string", "number", "interval", "word")


class _TokenStream:
    """The tokens read so far, and the parenthesis group the next one belongs to."""

    def __init__(self) -> None:
        self.tokens: List[DaxToken] = []
        self.current_group = 0
        self.group_stack = [0]  # Track nested groups
        self.sequence = 0

    def add(self, kind: str, value: str) -> None:
        """Append a token in the current group."""
        self.tokens.append(
            DaxToken(
                type=kind,
                value=value,
                group=self.current_group,
                parent_group=self.group_stack[-2] if len(self.group_stack) > 1 else 0,
                sequence=self.sequence,
            )
        )
        self.sequence += 1

    def open_group(self) -> None:
        """An opening parenthesis: a new group, nested in the current one."""
        self.current_group += 1
        self.group_stack.append(self.current_group)
        self.add("open_paren", "(")

    def close_group(self) -> None:
        """A closing parenthesis: back to the enclosing group."""
        self.add("close_paren", ")")
        if len(self.group_stack) > 1:
            self.group_stack.pop()
            self.current_group = self.group_stack[-1]


def _bracket_kind(
    bracketed: str, tokens: List[DaxToken], measures_list: List[str]
) -> str:
    """``measure`` or ``column`` for a ``[...]`` reference.

    A known measure name is a measure; a bracket after a table name (or a plain word) is
    that table's column; anything else is a measure reference.
    """
    if bracketed.strip("[]") in measures_list:
        return "measure"
    prev_idx = len(tokens) - 1
    while prev_idx >= 0 and tokens[prev_idx].type in ["whitespace"]:
        prev_idx -= 1
    if prev_idx >= 0 and tokens[prev_idx].type in ["table", "word"]:
        return "column"
    return "measure"


def _specific_signature(tokens: List[DaxToken]) -> str:
    """The signature with the actual values (functions, operators and commas lower case)."""
    specific_parts = []
    for token in tokens:
        if token.type in _LOWERED_TYPES:
            specific_parts.append(token.value.lower())
        elif token.type in _PAREN_TYPES or token.type in _VALUE_TYPES:
            specific_parts.append(token.value)
        # Skip whitespace
    return " ".join(specific_parts)


def _generic_signature(tokens: List[DaxToken]) -> str:
    """The signature with a ``<<type:n>>`` placeholder per distinct value of each type."""
    generic_parts = []
    # Track the unique values of each type, for numbering
    type_counters: Dict[str, Dict[str, int]] = {}
    for token in tokens:
        if token.type in _LOWERED_TYPES or token.type in _PAREN_TYPES:
            generic_parts.append(token.value.lower())
        elif token.type in _VALUE_TYPES:
            numbers = type_counters.setdefault(token.type, {})
            count = numbers.setdefault(token.value, len(numbers) + 1)
            generic_parts.append(f"<<{token.type}:{count}>>")
    return " ".join(generic_parts)


class DAXExpressionParser:
    """
    Comprehensive DAX Expression Parser.

    Provides both simple regex-based extraction and advanced token-based
    parsing with SQL transpilation capabilities.

    Features:
    - Simple parse() method for basic extraction (backward compatible)
    - Advanced parse_advanced() with full tokenization
    - DAX to SQL transpilation
    - Transpilability validation
    - Signature generation for pattern matching
    """

    # Common aggregation functions
    AGG_FUNCTIONS = [
        "SUM",
        "SUMX",
        "AVERAGE",
        "AVERAGEX",
        "COUNT",
        "COUNTX",
        "COUNTA",
        "COUNTAX",
        "DISTINCTCOUNT",
        "MIN",
        "MAX",
        "MINX",
        "MAXX",
    ]

    def __init__(self) -> None:
        """Initialize parser with transpilation engine."""
        self.logger = logging.getLogger(__name__)
        self.transpilation_engine = DaxToSqlTranspiler()

    def parse(self, expression: str) -> Dict[str, Any]:
        """
        Simple parse for basic extraction (backward compatible).

        Args:
            expression: DAX expression string

        Returns:
            {
                'base_formula': str,
                'source_table': str,
                'aggregation_type': str,
                'filters': List[str],
                'is_complex': bool,
            }
        """
        if not expression:
            return {
                "base_formula": "",
                "source_table": None,
                "aggregation_type": "SUM",
                "filters": [],
                "is_complex": False,
            }

        expression = expression.strip()

        # Detect complexity
        is_complex = "CALCULATE" in expression.upper()

        # Extract components
        aggregation_type = self._extract_aggregation(expression)
        base_formula = self._extract_base_formula(expression)
        source_table = self._extract_source_table(expression)
        filters = self._extract_filters(expression)

        return {
            "base_formula": base_formula,
            "source_table": source_table,
            "aggregation_type": aggregation_type,
            "filters": filters,
            "is_complex": is_complex,
        }

    def parse_advanced(
        self, expression: str, measures_list: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Advanced parse with full tokenization and transpilation.

        Args:
            expression: DAX expression string
            measures_list: List of known measure names

        Returns:
            {
                'tokens': List[DaxToken],
                'signature': str,
                'generic_signature': str,
                'is_transpilable': bool,
                'transpilability_reason': Optional[str],
                'transpiled_sql': Optional[str],
                'functions': List[DaxToken],
                'columns': List[DaxToken],
                'operators': List[DaxToken],
                'base_formula': str,
                'source_table': str,
                'aggregation_type': str,
            }
        """
        if not expression or not expression.strip():
            return self._empty_advanced_result()

        measures_list = measures_list or []

        # Step 1: Tokenize
        tokens = self._tokenize(expression, measures_list)

        # Step 2: Generate signatures
        signature, generic_signature = self._generate_signature(tokens)

        # Steps 3-4: Transpile, or record why the measure is a gap. A measure
        # is transpilable only when SQL actually came out.
        transpiled_sql, transpilability_reason = self.transpilation_engine.translate(
            generic_signature, tokens
        )
        is_transpilable = transpiled_sql is not None

        # Step 5: Extract components (for backward compatibility)
        simple_parse = self.parse(expression)

        # Step 6: Categorize tokens
        functions = [t for t in tokens if t.type == "function"]
        columns = [t for t in tokens if t.type == "column"]
        operators = [t for t in tokens if t.type == "operator"]

        return {
            "tokens": tokens,
            "signature": signature,
            "generic_signature": generic_signature,
            "is_transpilable": is_transpilable,
            "transpilability_reason": transpilability_reason,
            "transpiled_sql": transpiled_sql,
            "functions": functions,
            "columns": columns,
            "operators": operators,
            "base_formula": simple_parse["base_formula"],
            "source_table": simple_parse["source_table"],
            "aggregation_type": simple_parse["aggregation_type"],
        }

    def _empty_advanced_result(self) -> Dict[str, Any]:
        """Return empty result structure for advanced parsing."""
        return {
            "tokens": [],
            "signature": "",
            "generic_signature": "",
            "is_transpilable": False,
            "transpilability_reason": "Empty expression",
            "transpiled_sql": None,
            "functions": [],
            "columns": [],
            "operators": [],
            "base_formula": "",
            "source_table": None,
            "aggregation_type": "SUM",
        }

    def _tokenize(self, expression: str, measures_list: List[str]) -> List[DaxToken]:
        """
        Tokenize DAX expression into structured tokens.

        Args:
            expression: DAX expression
            measures_list: List of known measure names for disambiguation

        Returns:
            List of DaxToken objects
        """
        # Clean expression
        expr = self._clean_whitespace(expression)
        stream = _TokenStream()
        i = 0
        while i < len(expr):
            i = self._read_token(expr, i, stream, measures_list)

        # Post-processing: identify comparison groups
        self._identify_comparison_groups(stream.tokens)

        return stream.tokens

    def _read_token(
        self, expr: str, i: int, stream: _TokenStream, measures_list: List[str]
    ) -> int:
        """Read the token at ``i`` into ``stream``; the position after it."""
        char = expr[i]
        if char.isspace():
            return i + 1
        if char == "(":
            stream.open_group()
            return i + 1
        if char == ")":
            stream.close_group()
            return i + 1
        if char == ",":
            stream.add("comma", ",")
            return i + 1
        return self._read_value_token(expr, i, stream, measures_list)

    def _read_value_token(
        self, expr: str, i: int, stream: _TokenStream, measures_list: List[str]
    ) -> int:
        """Read a string, reference, number, operator or word at ``i`` into ``stream``."""
        char = expr[i]
        if char in ['"', "'"]:
            value, new_i = self._extract_string(expr, i, char)
            stream.add("string", value)
        elif char == "[":
            # table[column] or [measure]
            value, new_i = self._extract_bracketed(expr, i)
            stream.add(_bracket_kind(value, stream.tokens, measures_list), value)
        elif char.isdigit() or (
            char == "." and i + 1 < len(expr) and expr[i + 1].isdigit()
        ):
            value, new_i = self._extract_number(expr, i)
            stream.add("number", value)
        elif i + 1 < len(expr) and expr[i : i + 2] in _OPERATORS:
            # Two-char operators are checked first
            stream.add("operator", expr[i : i + 2])
            new_i = i + 2
        elif char in _OPERATORS:
            value, new_i = self._extract_operator(expr, i)
            stream.add("operator", value)
        elif char.isalpha() or char == "_":
            # Words (functions, table names, etc.)
            value, new_i = self._extract_word(expr, i)
            followed_by_bracket = (
                new_i < len(expr) and expr[new_i : new_i + 1].strip() == "["
            )
            stream.add(
                self._word_kind(value, followed_by_bracket, stream, measures_list),
                value,
            )
        else:
            new_i = i + 1  # Unknown character - skip
        return new_i

    def _word_kind(
        self,
        word: str,
        followed_by_bracket: bool,
        stream: _TokenStream,
        measures_list: List[str],
    ) -> str:
        """The token type of a word: a function, a table (before ``[``), a known measure,
        a DATEDIFF interval, or a plain word."""
        word_upper = word.upper()
        if word_upper in _FUNCTIONS:
            return "function"
        if followed_by_bracket:
            return "table"
        if word in measures_list:
            return "measure"
        if word_upper in _INTERVAL_WORDS:
            # Check context - if in DATEDIFF, it's an interval
            if self._is_interval_context(stream.tokens, stream.current_group):
                return "interval"
            return "function"
        return "word"

    def _generate_signature(self, tokens: List[DaxToken]) -> Tuple[str, str]:
        """
        Generate both specific and generic signatures from tokens.

        Args:
            tokens: List of tokens

        Returns:
            (specific_signature, generic_signature)
            - specific_signature: Preserves actual values
            - generic_signature: Uses placeholders (<<type:n>>)
        """
        if not tokens:
            return ("", "")
        return (_specific_signature(tokens), _generic_signature(tokens))

    def _clean_whitespace(self, expression: str) -> str:
        """
        Normalize whitespace in expression while preserving strings.

        Args:
            expression: DAX expression

        Returns:
            Expression with normalized whitespace
        """
        # Replace multiple spaces with single space (except in strings)
        # This is a simple version - more sophisticated handling could be added
        result = []
        in_string = False
        quote_char = None

        for char in expression:
            if char in ['"', "'"]:
                if not in_string:
                    in_string = True
                    quote_char = char
                elif char == quote_char:
                    in_string = False
                    quote_char = None

            result.append(char)

        return "".join(result)

    def _extract_word(self, expression: str, i: int) -> Tuple[str, int]:
        """Extract a word (function name, table name, etc.)."""
        start = i
        while i < len(expression) and (
            expression[i].isalnum() or expression[i] in ["_", "."]
        ):
            i += 1
        return (expression[start:i], i)

    def _extract_bracketed(self, expression: str, i: int) -> Tuple[str, int]:
        """Extract content within brackets [...]."""
        start = i
        i += 1  # Skip opening bracket
        while i < len(expression) and expression[i] != "]":
            i += 1
        i += 1  # Include closing bracket
        return (expression[start:i], i)

    def _extract_string(self, expression: str, i: int, quote: str) -> Tuple[str, int]:
        """Extract quoted string."""
        start = i
        i += 1  # Skip opening quote
        while i < len(expression) and expression[i] != quote:
            i += 1
        i += 1  # Include closing quote
        return (expression[start:i], i)

    def _extract_number(self, expression: str, i: int) -> Tuple[str, int]:
        """Extract number (integer or decimal)."""
        start = i
        has_decimal = False
        while i < len(expression):
            if expression[i].isdigit():
                i += 1
            elif expression[i] == "." and not has_decimal:
                has_decimal = True
                i += 1
            else:
                break
        return (expression[start:i], i)

    def _extract_operator(self, expression: str, i: int) -> Tuple[str, int]:
        """Extract operator."""
        # Already handled multi-char operators before calling this
        return (expression[i], i + 1)

    def _is_interval_context(self, tokens: List[DaxToken], current_group: int) -> bool:
        """Check if current position is in an interval context (e.g., DATEDIFF third argument)."""
        # Look for DATEDIFF function in parent groups
        for token in reversed(tokens):
            if (
                token.group == current_group
                and token.type == "function"
                and token.value.upper() == "DATEDIFF"
            ):
                # Count commas to determine position - if we're after 2nd comma, it's interval position
                comma_count = sum(
                    1 for t in tokens if t.group == current_group and t.type == "comma"
                )
                return comma_count >= 2
        return False

    def _identify_comparison_groups(self, tokens: List[DaxToken]) -> None:
        """Identify groups that represent comparisons and mark them."""
        # Find groups with comparison operators (==, !=, <, >, etc.)
        comparison_groups = set()

        for token in tokens:
            if token.type == "operator" and token.value in [
                "==",
                "!=",
                "<",
                ">",
                "<=",
                ">=",
                "<>",
                "=",
            ]:
                comparison_groups.add(token.group)

        # Mark all tokens in comparison groups
        for token in tokens:
            if token.group in comparison_groups:
                token.group_type = "comparison"  # DAX lexer token kind, not a credential — nosemgrep: tmp.databricks.auth.hardcoded-secret-assignment

    def _extract_aggregation(self, expression: str) -> str:
        """Extract aggregation type from expression."""
        expr_upper = expression.upper()

        for agg in self.AGG_FUNCTIONS:
            if agg in expr_upper:
                return agg

        return "SUM"  # Default

    def _extract_base_formula(self, expression: str) -> str:
        """
        Extract the base formula (innermost aggregation operand).

        Example:
            SUM(Table[Column]) -> Table[Column]
            CALCULATE(SUM(Sales[Amount])) -> Sales[Amount]
        """
        # Simple extraction for common patterns
        # Look for pattern: FUNCTION(Table[Column])
        pattern = r"\w+\[([^\]]+)\]"
        match = re.search(pattern, expression)

        if match:
            return match.group(1)

        # If no match, return the expression itself (simplified)
        # Remove outer function calls
        expr = expression.strip()
        for agg in self.AGG_FUNCTIONS:
            pattern = rf"{agg}\s*\("
            expr = re.sub(pattern, "", expr, flags=re.IGNORECASE)

        # Remove trailing parentheses
        while expr.endswith(")"):
            expr = expr[:-1]

        return expr.strip()

    def _extract_source_table(self, expression: str) -> Optional[str]:
        """
        Extract source table name from expression.

        Example:
            SUM(FactSales[Amount]) -> FactSales
            CALCULATE(COUNT(DimCustomer[ID])) -> DimCustomer
        """
        # Look for pattern: Table[Column]
        pattern = r"(\w+)\["
        match = re.search(pattern, expression)

        if match:
            return match.group(1)

        return None

    def _extract_filters(self, expression: str) -> List[str]:
        """
        Extract filter conditions from CALCULATE expressions.

        Example:
            CALCULATE(SUM(Sales[Amount]), Region[Name] = "EMEA") -> ["Region[Name] = \"EMEA\""]
        """
        filters: List[str] = []

        # Check if this is a CALCULATE expression
        if "CALCULATE" not in expression.upper():
            return filters

        # Find the arguments after the first argument in CALCULATE
        # Pattern: CALCULATE(agg_expr, filter1, filter2, ...)
        try:
            # Find the opening paren of CALCULATE
            calc_match = re.search(r"CALCULATE\s*\(", expression, re.IGNORECASE)
            if not calc_match:
                return filters

            start_idx = calc_match.end()
            # Find matching closing paren
            paren_count = 1
            i = start_idx
            while i < len(expression) and paren_count > 0:
                if expression[i] == "(":
                    paren_count += 1
                elif expression[i] == ")":
                    paren_count -= 1
                i += 1

            # Extract content between parens
            content = expression[start_idx : i - 1]

            # Split by commas (accounting for nested parens)
            parts = self._smart_split(content, ",")

            # Skip first part (aggregation expression), rest are filters
            if len(parts) > 1:
                filters = [self._format_filter(f.strip()) for f in parts[1:]]

        except Exception as e:
            self.logger.debug(f"Error extracting filters: {e}")

        return filters

    def _smart_split(self, text: str, delimiter: str = ",") -> List[str]:
        """
        Split text by delimiter, respecting nested parentheses and quotes.

        Args:
            text: Text to split
            delimiter: Delimiter character

        Returns:
            List of split parts
        """
        parts = []
        current = []
        paren_depth = 0
        in_string = False
        quote_char = None

        for char in text:
            if char in ['"', "'"]:
                if not in_string:
                    in_string = True
                    quote_char = char
                elif char == quote_char:
                    in_string = False
                    quote_char = None
                current.append(char)
            elif in_string:
                current.append(char)
            elif char == "(":
                paren_depth += 1
                current.append(char)
            elif char == ")":
                paren_depth -= 1
                current.append(char)
            elif char == delimiter and paren_depth == 0:
                parts.append("".join(current))
                current = []
            else:
                current.append(char)

        if current:
            parts.append("".join(current))

        return parts

    def _format_filter(self, filter_condition: str) -> str:
        """Format a filter condition for consistency."""
        # Remove extra whitespace
        filter_condition = " ".join(filter_condition.split())
        return filter_condition
