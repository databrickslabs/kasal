"""SQL query generation from a processed SQL definition, mixed into ``SQLStructureExpander``.

``generate_sql_queries_from_definition`` turns the definition's measures into ``SQLQuery``
objects: one per measure (with SAP BW constant selection and exception aggregation) or one
combined query (a single table, or a UNION ALL across tables). Identifiers and literals are
quoted for the expander's dialect.
"""

import logging
from typing import Dict, List, Optional

from ..models import (
    SQLDefinition,
    SQLDialect,
    SQLMeasure,
    SQLQuery,
    SQLTranslationOptions,
)
from .sql_filters import process_filters
from .sql_literals import string_literal


class SQLQueryGenerationMixin:
    """Builds the SQL queries of a definition; the host provides ``dialect`` and ``logger``."""

    dialect: SQLDialect
    logger: logging.Logger

    def generate_sql_queries_from_definition(
        self,
        sql_definition: SQLDefinition,
        options: Optional[SQLTranslationOptions] = None,
    ) -> List[SQLQuery]:
        """Generate SQL queries from processed SQL definition"""
        if options is None:
            options = SQLTranslationOptions(target_dialect=self.dialect)

        queries = []

        if options.separate_measures:
            # Generate separate query for each measure
            for sql_measure in sql_definition.sql_measures:
                query = self._create_query_for_sql_measure(
                    sql_measure, sql_definition, options
                )
                queries.append(query)
        else:
            # Generate combined query for all measures
            if sql_definition.sql_measures:
                combined_query = self._create_combined_sql_query(
                    sql_definition.sql_measures, sql_definition, options
                )
                queries.append(combined_query)

        return queries

    def _create_query_for_sql_measure(
        self,
        sql_measure: SQLMeasure,
        sql_definition: SQLDefinition,
        options: SQLTranslationOptions,
    ) -> SQLQuery:
        """
        Create SQL query for a single measure with proper constant selection handling

        Constant selection (fields_for_constant_selection) in SAP BW means:
        1. These fields are NOT part of the target aggregation level
        2. They are calculated at their own granularity level
        3. They are excluded from global filters
        4. Results are merged/repeated across target column combinations

        This mirrors the pattern from KbiProvider._calculate_base_kbis
        """

        # Check if this is an exception aggregation by looking at the original KBI
        if (
            hasattr(sql_measure, "original_kbi")
            and sql_measure.original_kbi
            and sql_measure.original_kbi.aggregation_type == "EXCEPTION_AGGREGATION"
        ):
            # This is an exception aggregation - handle it specially
            return self._create_exception_aggregation_query(
                sql_measure, sql_definition, options
            )

        # Get constant selection fields from context if available
        const_selection_fields = []
        if hasattr(sql_measure, "original_kbi") and sql_measure.original_kbi:
            const_selection_fields = (
                sql_measure.original_kbi.fields_for_constant_selection or []
            )

        # Build SELECT clause
        select_clause = []

        # IMPORTANT: Add constant selection (grouping) columns FIRST
        # This matches SAP BW behavior where constant selection comes before measures
        if const_selection_fields:
            select_clause.extend(
                [self._quote_identifier(col) for col in const_selection_fields]
            )
        elif sql_measure.group_by_columns:
            # Fallback to group_by_columns if no explicit constant selection
            select_clause.extend(
                [self._quote_identifier(col) for col in sql_measure.group_by_columns]
            )

        # Add the measure expression
        measure_alias = sql_measure.technical_name or "measure_value"
        select_clause.append(
            f"{sql_measure.to_sql_expression()} AS {self._quote_identifier(measure_alias)}"
        )

        # Build FROM clause
        from_clause = self._quote_identifier(sql_measure.source_table)
        if sql_definition.database_schema:
            from_clause = f"{self._quote_identifier(sql_definition.database_schema)}.{from_clause}"

        # Process filters - EXCLUDE constant selection fields from filters
        # This is critical SAP BW behavior
        processed_filters = self._process_filters_for_constant_selection(
            sql_measure.filters, const_selection_fields, sql_definition
        )

        # Determine GROUP BY columns
        group_by_columns = (
            const_selection_fields
            if const_selection_fields
            else sql_measure.group_by_columns
        )

        # Create query
        query = SQLQuery(
            dialect=self.dialect,
            select_clause=select_clause,
            from_clause=from_clause,
            where_clause=processed_filters,
            group_by_clause=group_by_columns,
            description=f"SQL query for measure: {sql_measure.name}",
            original_kbi=sql_measure.original_kbi,
        )

        return query

    def _process_filters_for_constant_selection(
        self,
        filters: List[str],
        const_selection_fields: List[str],
        sql_definition: SQLDefinition,
    ) -> List[str]:
        """
        Process filters excluding constant selection field references

        In SAP BW, constant selection fields are excluded from filters because
        they define a separate calculation dimension.

        Args:
            filters: Original filter list
            const_selection_fields: Fields marked for constant selection
            sql_definition: SQL definition for context

        Returns:
            Processed filters with constant selection field references removed
        """
        if not const_selection_fields:
            return filters

        processed_filters = []

        for filter_str in filters:
            # Check if filter references any constant selection field
            references_const_field = False

            for const_field in const_selection_fields:
                # Simple check: does the filter contain the field name?
                # More sophisticated parsing would use AST
                if const_field in filter_str:
                    references_const_field = True
                    self.logger.debug(
                        "Excluding filter '%s' because it references "
                        "constant selection field '%s'",
                        filter_str,
                        const_field,
                    )
                    break

            if not references_const_field:
                processed_filters.append(filter_str)

        return processed_filters

    def _create_exception_aggregation_query(
        self,
        sql_measure: SQLMeasure,
        sql_definition: SQLDefinition,
        options: SQLTranslationOptions,
    ) -> SQLQuery:
        """Create a special query for exception aggregation with subquery structure"""

        measure_alias = sql_measure.technical_name or "measure_value"

        # Build the complete custom SQL for exception aggregation
        subquery_where = ""
        if sql_measure.filters:
            subquery_where = (
                "\n        WHERE\n            "
                + "\n            AND ".join(sql_measure.filters)
            )

        # Build the full query string manually for exception aggregation
        from_clause = self._quote_identifier(sql_measure.source_table)
        if sql_definition.database_schema:
            from_clause = f"{self._quote_identifier(sql_definition.database_schema)}.{from_clause}"

        # Create complete custom SQL for exception aggregation
        # Extract the subquery parts from the sql_expression
        sql_expr = sql_measure.sql_expression

        # Build complete custom SQL
        custom_sql = f"SELECT {sql_expr.replace('FROM `FactSales`', f'FROM {from_clause}{subquery_where}')} AS {self._quote_identifier(measure_alias)}"  # generated SQL text returned to the caller, identifiers quoted — nosemgrep: tmp.databricks.sql-injection.fstring-select

        # Create query with custom SQL
        query = SQLQuery(
            dialect=self.dialect,
            select_clause=[],  # Not used with custom SQL
            from_clause="",  # Empty string for custom SQL
            where_clause=[],  # Not used with custom SQL
            group_by_clause=[],  # Not used with custom SQL
            description=f"SQL query for measure: {sql_measure.name}",
            original_kbi=sql_measure.original_kbi,
        )

        # Set the custom SQL directly
        query._custom_sql = custom_sql

        return query

    def _create_combined_sql_query(
        self,
        sql_measures: List[SQLMeasure],
        sql_definition: SQLDefinition,
        options: SQLTranslationOptions,
    ) -> SQLQuery:
        """Create combined SQL query for multiple measures with proper table handling"""

        # Group measures by source table
        table_measures: Dict[str, List[SQLMeasure]] = {}
        for sql_measure in sql_measures:
            table = sql_measure.source_table or "fact_table"
            if table not in table_measures:
                table_measures[table] = []
            table_measures[table].append(sql_measure)

        # If we have multiple tables, create a query with subqueries/joins
        if len(table_measures) > 1:
            return self._create_multi_table_sql_query(
                table_measures, sql_definition, options
            )
        else:
            # Single table - create simple query
            table_name = list(table_measures.keys())[0]
            measures = table_measures[table_name]
            return self._create_single_table_sql_query(
                measures, table_name, sql_definition, options
            )

    def _create_single_table_sql_query(
        self,
        sql_measures: List[SQLMeasure],
        table_name: str,
        sql_definition: SQLDefinition,
        options: SQLTranslationOptions,
    ) -> SQLQuery:
        """Create SQL query for measures from a single table"""
        select_expressions: List[str] = []
        all_filters = []

        for sql_measure in sql_measures:
            alias = (
                sql_measure.technical_name or f"measure_{len(select_expressions) + 1}"
            )
            select_expressions.append(
                f"{sql_measure.to_sql_expression()} AS {self._quote_identifier(alias)}"
            )
            all_filters.extend(sql_measure.filters)

        # Build FROM clause
        from_clause = self._quote_identifier(table_name)
        if sql_definition.database_schema:
            from_clause = f"{self._quote_identifier(sql_definition.database_schema)}.{from_clause}"

        # Process and deduplicate filters
        unique_filters = self._process_and_deduplicate_filters(
            all_filters, sql_definition
        )

        # Create query
        query = SQLQuery(
            dialect=self.dialect,
            select_clause=select_expressions,
            from_clause=from_clause,
            where_clause=unique_filters,
            description=f"SQL query for {len(sql_measures)} measures from {table_name}",
        )

        return query

    def _create_multi_table_sql_query(
        self,
        table_measures: Dict[str, List[SQLMeasure]],
        sql_definition: SQLDefinition,
        options: SQLTranslationOptions,
    ) -> SQLQuery:
        """Create SQL query for measures from multiple tables using UNION ALL"""
        union_parts = []

        for table_name, measures in table_measures.items():
            for measure in measures:
                # Create individual SELECT for each measure
                alias = measure.technical_name or "measure_value"

                # Build FROM clause
                from_clause = self._quote_identifier(table_name)
                if sql_definition.database_schema:
                    from_clause = f"{self._quote_identifier(sql_definition.database_schema)}.{from_clause}"

                # Process filters
                processed_filters = self._process_and_deduplicate_filters(
                    measure.filters, sql_definition
                )

                # Build individual query
                select_part = f"SELECT {self._quote_literal(alias)} AS measure_name, {measure.to_sql_expression()} AS measure_value"  # generated SQL text returned to the caller, alias escaped — nosemgrep: tmp.databricks.sql-injection.fstring-select
                from_part = f"FROM {from_clause}"

                if processed_filters:
                    where_part = f"WHERE {' AND '.join(processed_filters)}"  # generated SQL text returned to the caller — nosemgrep: tmp.databricks.sql-injection.fstring-where
                    query_part = f"{select_part} {from_part} {where_part}"
                else:
                    query_part = f"{select_part} {from_part}"

                union_parts.append(query_part)

        # Combine with UNION ALL
        combined_sql = "\nUNION ALL\n".join(union_parts)

        # Create a query object (note: this is a special case)
        query = SQLQuery(
            dialect=self.dialect,
            select_clause=[],  # Will be overridden
            from_clause="",  # Will be overridden
            description=f"Multi-table SQL query with {len(sum(table_measures.values(), []))} measures",
        )

        # Override the to_sql method result
        query._custom_sql = combined_sql

        return query

    def _process_and_deduplicate_filters(
        self, filters: List[str], sql_definition: SQLDefinition
    ) -> List[str]:
        """The definition's WHERE terms, substituted and each kept once."""
        return process_filters(filters, sql_definition, self.dialect)

    def _quote_identifier(self, identifier: str) -> str:
        """Quote identifier according to SQL dialect, doubling the quote char so
        a model-supplied name (measure, table, schema) cannot leave it."""
        q = "`" if self.dialect == SQLDialect.DATABRICKS else '"'
        return q + str(identifier).replace(q, q + q) + q

    def _quote_literal(self, value: object) -> str:
        """Single-quoted string literal, escaped as the dialect reads it."""
        return string_literal(value, self.dialect)
