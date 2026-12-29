"""detect_and_build_aggregation end to end, including exceptions and display signs."""

from src.services.converters.formats.powerbi.helpers.dax_aggregations import (
    detect_and_build_aggregation,
)


class TestDetectAndBuildAggregationExtended:
    """Extended tests for detect_and_build_aggregation function"""

    def test_sum_with_source_table(self):
        """Test SUM with explicit source table"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "FactSales",
                "aggregation_type": "SUM",
            }
        )
        assert "SUM" in result.upper()
        assert "FactSales" in result
        assert "amount" in result

    def test_count_aggregation(self):
        """Test COUNT aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "order_id",
                "source_table": "Orders",
                "aggregation_type": "COUNT",
            }
        )
        assert "COUNT" in result.upper()

    def test_average_aggregation(self):
        """Test AVERAGE aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "price",
                "source_table": "Products",
                "aggregation_type": "AVERAGE",
            }
        )
        assert "AVERAGE" in result.upper()

    def test_min_aggregation(self):
        """Test MIN aggregation"""
        result = detect_and_build_aggregation(
            {"formula": "price", "source_table": "Products", "aggregation_type": "MIN"}
        )
        assert "MIN" in result.upper()

    def test_max_aggregation(self):
        """Test MAX aggregation"""
        result = detect_and_build_aggregation(
            {"formula": "price", "source_table": "Products", "aggregation_type": "MAX"}
        )
        assert "MAX" in result.upper()

    def test_distinctcount_aggregation(self):
        """Test DISTINCTCOUNT aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "customer_id",
                "source_table": "Sales",
                "aggregation_type": "DISTINCTCOUNT",
            }
        )
        assert "DISTINCTCOUNT" in result.upper()

    def test_countrows_aggregation(self):
        """Test COUNTROWS aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "order_id",
                "source_table": "Orders",
                "aggregation_type": "COUNTROWS",
            }
        )
        assert "COUNTROWS" in result.upper()

    def test_divide_aggregation(self):
        """Test DIVIDE aggregation with slash formula"""
        result = detect_and_build_aggregation(
            {
                "formula": "revenue/orders",
                "source_table": "Sales",
                "aggregation_type": "DIVIDE",
            }
        )
        assert "DIVIDE" in result.upper()

    def test_weighted_average_aggregation(self):
        """Test WEIGHTED_AVERAGE aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "price",
                "source_table": "Products",
                "aggregation_type": "WEIGHTED_AVERAGE",
                "weight_column": "quantity",
            }
        )
        assert "SUMX" in result.upper() or "DIVIDE" in result.upper()
        assert "quantity" in result

    def test_variance_aggregation(self):
        """Test VARIANCE aggregation"""
        result = detect_and_build_aggregation(
            {
                "formula": "actual",
                "source_table": "Budget",
                "aggregation_type": "VARIANCE",
                "target_column": "budget",
            }
        )
        assert "SUM" in result.upper()
        assert "actual" in result
        assert "budget" in result
        assert "-" in result

    def test_exception_aggregation_type(self):
        """Test EXCEPTION_AGGREGATION type"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "Sales",
                "aggregation_type": "EXCEPTION_AGGREGATION",
                "exception_aggregation": "SUM",
                "fields_for_exception_aggregation": ["product_id"],
            }
        )
        assert "SUMX" in result.upper() or "SUMMARIZE" in result.upper()

    def test_display_sign_negative_applied(self):
        """Test display_sign = -1 is applied to result"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "Sales",
                "aggregation_type": "SUM",
                "display_sign": -1,
            }
        )
        assert "-1" in result or "(-1)" in result

    def test_display_sign_custom_applied(self):
        """Test non-standard display_sign is applied"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "Sales",
                "aggregation_type": "SUM",
                "display_sign": 3,
            }
        )
        assert "3" in result

    def test_exception_null_to_zero(self):
        """Test exception handling with null_to_zero"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "Sales",
                "aggregation_type": "SUM",
                "exceptions": [{"type": "null_to_zero"}],
            }
        )
        assert "ISBLANK" in result

    def test_exception_negative_to_zero(self):
        """Test exception handling with negative_to_zero"""
        result = detect_and_build_aggregation(
            {
                "formula": "amount",
                "source_table": "Sales",
                "aggregation_type": "SUM",
                "exceptions": [{"type": "negative_to_zero"}],
            }
        )
        assert "MAX" in result
        assert "0" in result

    def test_default_source_table(self):
        """Test default source table is used when not provided"""
        result = detect_and_build_aggregation(
            {"formula": "amount", "aggregation_type": "SUM"}
        )
        assert "Table" in result  # Default is 'Table'
        assert "SUM" in result.upper()

    def test_no_formula(self):
        """Test with empty formula"""
        result = detect_and_build_aggregation(
            {"formula": "", "source_table": "Sales", "aggregation_type": "SUM"}
        )
        # Should not crash, returns something
        assert result is not None

    def test_calculated_type(self):
        """Test CALCULATED type returns formula as-is"""
        formula = "[revenue] - [cost]"
        result = detect_and_build_aggregation(
            {
                "formula": formula,
                "source_table": "Sales",
                "aggregation_type": "CALCULATED",
            }
        )
        assert formula in result
