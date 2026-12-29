"""
SQL Structure Processor for YAML2DAX SQL Translation
Handles SQL equivalent of SAP BW structures and time intelligence in SQL
"""

import logging
import re
from typing import Any, Dict, List, Optional, Set, Union, cast

from ....base.models import KPI, KPIDefinition, Structure
from ....common.transformers.formula import KBIDependencyResolver, KbiFormulaParser
from ..models import (
    SQLAggregationType,
    SQLDefinition,
    SQLDialect,
    SQLMeasure,
    SQLStructure,
    SQLTranslationOptions,
)
from .sql_context import SQLBaseKBIContext, SQLKBIContextCache
from .sql_queries import SQLQueryGenerationMixin


class SQLStructureExpander(SQLQueryGenerationMixin):
    """Processes SQL structures (equivalent to SAP BW structures) for time intelligence and reusable SQL logic.

    Query generation from the processed definition lives in ``SQLQueryGenerationMixin``
    (``sql_queries``).
    """

    def __init__(self, dialect: SQLDialect = SQLDialect.STANDARD):
        self.dialect = dialect
        self.logger = logging.getLogger(__name__)
        self.processed_definitions: List[SQLDefinition] = []

        # Context tracking - mirrors reference KbiProvider pattern
        self._kbi_contexts: SQLKBIContextCache = SQLKBIContextCache()
        self._base_kbi_contexts: Set[SQLBaseKBIContext] = set()

        # Formula parsing and dependency resolution
        self._formula_parser: KbiFormulaParser = KbiFormulaParser()
        self._dependency_resolver: KBIDependencyResolver = KBIDependencyResolver(
            self._formula_parser
        )

    def process_definition(
        self, definition: KPIDefinition, options: Optional[SQLTranslationOptions] = None
    ) -> SQLDefinition:
        """
        Process a KPI definition and expand KBIs with applied structures for SQL

        Args:
            definition: Original KPI definition with structures
            options: SQL translation options

        Returns:
            Expanded SQL definition with combined KBI+structure measures
        """
        if options is None:
            options = SQLTranslationOptions(target_dialect=self.dialect)

        # Create base SQL definition
        sql_definition = SQLDefinition(
            description=definition.description,
            technical_name=definition.technical_name,
            dialect=self.dialect,
            default_variables=definition.default_variables,
            original_kbis=definition.kpis,
        )

        # Add filters from definition for variable substitution
        if definition.filters:
            sql_definition.filters = definition.filters

        if not definition.structures:
            # No structures defined, process KBIs directly
            sql_definition.sql_measures = self._convert_kbis_to_sql_measures(
                definition.kpis, definition, options
            )
            return sql_definition

        # Convert SAP BW structures to SQL structures
        sql_structures = self._convert_structures_to_sql(
            definition.structures, definition
        )
        sql_definition.sql_structures = sql_structures

        # Build KBI lookup for dependency resolution
        self.logger.info("Building KBI lookup table for dependency resolution...")
        self._dependency_resolver.build_kbi_lookup(definition.kpis)

        # Build dependency tree for all KBIs to track contexts
        # This mirrors KbiProvider._load_kbi_contexts
        self.logger.info("Building KBI dependency tree and tracking contexts...")
        for kpi in definition.kpis:
            self._build_kbi_dependency_tree(kpi)

        self.logger.info(
            f"Found {len(self._base_kbi_contexts)} unique base KBI contexts"
        )

        # Process KBIs with structure expansion
        expanded_sql_measures = []

        for kpi in definition.kpis:
            if kpi.apply_structures:
                # Create combined SQL measures for each applied structure
                combined_measures = self._create_combined_sql_measures(
                    kpi, sql_structures, kpi.apply_structures, definition, options
                )
                expanded_sql_measures.extend(combined_measures)
            else:
                # No structures applied, convert KBI directly
                sql_measure = self._convert_kbi_to_sql_measure(kpi, definition, options)
                expanded_sql_measures.append(sql_measure)

        sql_definition.sql_measures = expanded_sql_measures
        return sql_definition

    def _build_kbi_dependency_tree(
        self, kbi: KPI, parent_kbis: Optional[List[KPI]] = None
    ) -> None:
        """
        Build KBI dependency tree and track base KBI contexts

        Mirrors KbiProvider._load_kbi_contexts pattern:
        - Recursively traverse KBI formula dependencies
        - Track base KBIs with their parent context
        - Build filter chains for each unique context

        Args:
            kbi: KBI to process
            parent_kbis: Parent KBIs in dependency chain
        """
        if self._is_base_kbi(kbi):
            # This is a base KBI (leaf node) - create context
            context = SQLBaseKBIContext.get_kbi_context(kbi, parent_kbis)
            self._base_kbi_contexts.add(context)
            self._kbi_contexts.add_context(context)

            self.logger.debug(f"Added base KBI context: {context}")

            # Also create contexts with each parent in the chain
            # This handles cases where the same base KBI is used with different filter combinations
            if parent_kbis:
                for i in range(len(parent_kbis)):
                    partial_context = SQLBaseKBIContext.get_kbi_context(
                        kbi, parent_kbis[i:]
                    )
                    self._base_kbi_contexts.add(partial_context)
                    self._kbi_contexts.add_context(partial_context)
        else:
            # Non-base KBI - recurse through formula dependencies
            parent_kbis = SQLBaseKBIContext.append_dependency(kbi, parent_kbis)

            # Extract KBIs from formula and recurse
            formula_kbis = self._extract_formula_kbis(kbi)
            for child_kbi in formula_kbis:
                self._build_kbi_dependency_tree(child_kbi, parent_kbis)

    def _is_base_kbi(self, kbi: KPI) -> bool:
        """
        Check if KBI is a base KBI (no formula dependencies)

        A base KBI is one that:
        - Has a simple column reference formula (not a complex expression)
        - OR has aggregation_type that indicates direct column aggregation
        - OR has no other KBIs in its formula

        Args:
            kbi: KBI to check

        Returns:
            True if this is a base KBI
        """
        if not kbi.formula:
            return True

        # Check if formula is a simple column reference
        if self._is_simple_column_reference(kbi.formula):
            return True

        # Check if formula contains references to other KBIs
        # (In real implementation, you'd parse the formula to find KBI references)
        formula_kbis = self._extract_formula_kbis(kbi)
        return len(formula_kbis) == 0

    def _extract_formula_kbis(self, kbi: KPI) -> List[KPI]:
        """
        Extract KBI dependencies from a formula

        Uses KbiFormulaParser to:
        - Parse the formula into tokens
        - Identify KBI references (e.g., [KBI_NAME] or {KBI_NAME} syntax)
        - Look up those KBIs in the definition via dependency resolver
        - Return the list of dependent KBIs

        Args:
            kbi: KBI to extract dependencies from

        Returns:
            List of KBIs referenced in the formula
        """
        if not kbi.formula:
            return []

        # Use dependency resolver to extract and resolve KBI references
        formula_kbis = self._dependency_resolver.resolve_formula_kbis(kbi)

        if formula_kbis:
            self.logger.debug(
                f"KBI '{kbi.technical_name}' depends on {len(formula_kbis)} other KBIs: "
                f"{[k.technical_name for k in formula_kbis]}"
            )

        return formula_kbis

    def _convert_structures_to_sql(
        self, structures: Dict[str, Structure], definition: KPIDefinition
    ) -> Dict[str, SQLStructure]:
        """Convert SAP BW structures to SQL structures"""
        sql_structures = {}

        for struct_name, structure in structures.items():
            converted_filters = self._convert_filters_to_sql(
                structure.filters, definition
            )

            sql_structure = SQLStructure(
                description=structure.description,
                filters=converted_filters,
                formula=structure.formula,
                display_sign=structure.display_sign,
            )

            # Handle time intelligence specific logic
            if self._is_time_intelligence_structure(struct_name, structure):
                sql_structure = self._enhance_time_intelligence_sql_structure(
                    sql_structure, struct_name, structure
                )

            sql_structures[struct_name] = sql_structure
            self.logger.debug(
                "structure %s: filters %s -> %s",
                struct_name,
                structure.filters,
                sql_structure.filters,
            )

        return sql_structures

    def _is_time_intelligence_structure(
        self, struct_name: str, structure: Structure
    ) -> bool:
        """Check if structure is time intelligence related"""
        time_patterns = ["ytd", "ytg", "prior", "year", "period", "quarter", "month"]
        struct_name_lower = struct_name.lower()

        return any(pattern in struct_name_lower for pattern in time_patterns)

    def _enhance_time_intelligence_sql_structure(
        self, sql_structure: SQLStructure, struct_name: str, structure: Structure
    ) -> SQLStructure:
        """Enhance SQL structure with time intelligence specific SQL logic"""
        struct_name_lower = struct_name.lower()

        # Detect common date column patterns
        potential_date_columns = [
            "date",
            "fiscal_date",
            "period_date",
            "transaction_date",
            "created_date",
        ]

        # Try to find date column from filters
        date_column = None
        for filter_condition in cast(List[str], structure.filters):  # str filters
            for date_col in potential_date_columns:
                if date_col in filter_condition.lower():
                    date_column = date_col
                    break
            if date_column:
                break

        sql_structure.date_column = date_column

        # Add SQL-specific time intelligence logic
        if "ytd" in struct_name_lower:
            sql_structure.sql_template = self._create_ytd_sql_template(date_column)
        elif "ytg" in struct_name_lower:
            sql_structure.sql_template = self._create_ytg_sql_template(date_column)
        elif "prior" in struct_name_lower:
            sql_structure.sql_template = self._create_prior_period_sql_template(
                date_column
            )

        return sql_structure

    def _create_ytd_sql_template(self, date_column: Optional[str] = None) -> str:
        """Create SQL template for Year-to-Date calculations"""
        date_col = date_column or "fiscal_date"

        if self.dialect == SQLDialect.DATABRICKS:
            return f"""
            {date_col} >= DATE_TRUNC('year', CURRENT_DATE())
            AND {date_col} <= CURRENT_DATE()
            """
        else:  # STANDARD
            return f"""
            {date_col} >= DATE_TRUNC('year', CURRENT_DATE)
            AND {date_col} <= CURRENT_DATE
            """

    def _create_ytg_sql_template(self, date_column: Optional[str] = None) -> str:
        """Create SQL template for Year-to-Go calculations"""
        date_col = date_column or "fiscal_date"

        if self.dialect == SQLDialect.DATABRICKS:
            return f"""
            {date_col} > CURRENT_DATE()
            AND {date_col} <= DATE_TRUNC('year', CURRENT_DATE()) + INTERVAL 1 YEAR - INTERVAL 1 DAY
            """
        else:  # STANDARD
            return f"""
            {date_col} > CURRENT_DATE
            AND {date_col} <= DATE_TRUNC('year', CURRENT_DATE) + INTERVAL '1 year' - INTERVAL '1 day'
            """

    def _create_prior_period_sql_template(
        self, date_column: Optional[str] = None
    ) -> str:
        """Create SQL template for Prior Period calculations"""
        date_col = date_column or "fiscal_date"

        if self.dialect == SQLDialect.DATABRICKS:
            return f"""
            {date_col} >= DATE_TRUNC('year', CURRENT_DATE()) - INTERVAL 1 YEAR
            AND {date_col} <= DATE_TRUNC('year', CURRENT_DATE()) - INTERVAL 1 DAY
            """
        else:  # STANDARD
            return f"""
            {date_col} >= DATE_TRUNC('year', CURRENT_DATE) - INTERVAL '1 year'
            AND {date_col} <= DATE_TRUNC('year', CURRENT_DATE) - INTERVAL '1 day'
            """

    def _convert_filters_to_sql(
        self, filters: List[Union[str, Dict[str, Any]]], definition: KPIDefinition
    ) -> List[str]:
        """Convert SAP BW style filters to SQL WHERE conditions"""
        from .sql_aggregations import SQLFilterProcessor

        processor = SQLFilterProcessor(self.dialect)
        return processor.process_filters(
            cast(List[str], filters),  # SQL filters are strings only
            definition.default_variables,
            definition.filters,
        )

    def _convert_kbis_to_sql_measures(
        self, kpis: List[KPI], definition: KPIDefinition, options: SQLTranslationOptions
    ) -> List[SQLMeasure]:
        """Convert list of KBIs to SQL measures"""
        sql_measures = []

        for kpi in kpis:
            sql_measure = self._convert_kbi_to_sql_measure(kpi, definition, options)
            sql_measures.append(sql_measure)

        return sql_measures

    def _convert_kbi_to_sql_measure(
        self, kpi: KPI, definition: KPIDefinition, options: SQLTranslationOptions
    ) -> SQLMeasure:
        """Convert a single KPI to SQL measure"""
        from .sql_aggregations import detect_and_build_sql_aggregation

        # Build KPI definition dict for aggregation system
        kbi_dict = {
            "formula": kpi.formula,
            "source_table": kpi.source_table,
            "aggregation_type": kpi.aggregation_type,
            "display_sign": kpi.display_sign,
            "exceptions": kpi.exceptions or [],
            "weight_column": kpi.weight_column,
            "percentile": kpi.percentile,
            "target_column": kpi.target_column,
            "exception_aggregation": kpi.exception_aggregation,
            "fields_for_exception_aggregation": kpi.fields_for_exception_aggregation,
        }

        # Generate SQL expression
        sql_expression = detect_and_build_sql_aggregation(kbi_dict, self.dialect)

        # Determine aggregation type
        agg_type = self._map_to_sql_aggregation_type(kpi.aggregation_type)

        # Process filters
        sql_filters = self._convert_filters_to_sql(kpi.filters, definition)

        # Handle constant selection - get group by columns
        group_by_columns = []
        if kpi.fields_for_constant_selection:
            group_by_columns = list(kpi.fields_for_constant_selection)

        # Create SQL measure
        sql_measure = SQLMeasure(
            name=kpi.description or kpi.technical_name or "Unnamed Measure",
            description=kpi.description or "",
            sql_expression=sql_expression,
            aggregation_type=agg_type,
            source_table=kpi.source_table or "fact_table",
            source_column=(
                kpi.formula if self._is_simple_column_reference(kpi.formula) else None
            ),
            filters=sql_filters,
            group_by_columns=group_by_columns,  # Add constant selection fields
            display_sign=kpi.display_sign,
            technical_name=kpi.technical_name or "",
            original_kbi=kpi,
            dialect=self.dialect,
        )

        return sql_measure

    def _create_combined_sql_measures(
        self,
        base_kbi: KPI,
        sql_structures: Dict[str, SQLStructure],
        structure_names: List[str],
        definition: KPIDefinition,
        options: SQLTranslationOptions,
    ) -> List[SQLMeasure]:
        """Create combined KBI+structure SQL measures"""
        combined_measures = []

        for struct_name in structure_names:
            if struct_name not in sql_structures:
                self.logger.warning(
                    f"SQL structure '{struct_name}' not found, skipping"
                )
                continue

            sql_structure = sql_structures[struct_name]

            # Create combined measure name
            base_name = base_kbi.technical_name or self._generate_technical_name(
                base_kbi.description
            )
            combined_name = f"{base_name}_{struct_name}"

            # Create combined KBI for processing
            combined_kbi = self._create_combined_kbi(
                base_kbi, sql_structure, combined_name, definition
            )

            # Convert to SQL measure
            combined_sql_measure = self._convert_kbi_to_sql_measure(
                combined_kbi, definition, options
            )

            # Update description to reflect combination
            combined_sql_measure.name = (
                f"{base_kbi.description} - {sql_structure.description}"
            )
            combined_sql_measure.description = (
                f"{base_kbi.description} - {sql_structure.description}"
            )
            combined_sql_measure.technical_name = combined_name

            # Handle structure formulas that reference other structures
            if sql_structure.formula:
                combined_sql_measure = self._resolve_structure_formula_in_sql(
                    combined_sql_measure,
                    sql_structure,
                    sql_structures,
                    base_kbi,
                    definition,
                )

            combined_measures.append(combined_sql_measure)

        return combined_measures

    def _create_combined_kbi(
        self,
        base_kbi: KPI,
        sql_structure: SQLStructure,
        combined_name: str,
        definition: KPIDefinition,
    ) -> KPI:
        """Create a combined KPI that incorporates the SQL structure"""

        # Combine filters from base KBI and SQL structure
        combined_filters = list(base_kbi.filters) + list(sql_structure.filters)
        self.logger.debug(
            "combined KBI %s: filters %s", combined_name, combined_filters
        )

        # Determine aggregation type and formula
        if sql_structure.formula:
            # Structure has its own formula - this should be CALCULATED
            aggregation_type: Optional[str] = "CALCULATED"
            formula = sql_structure.formula
            source_table = None
        else:
            # Structure without formula - use base KBI with combined filters
            aggregation_type = base_kbi.aggregation_type
            formula = base_kbi.formula
            source_table = base_kbi.source_table

        # Apply structure's display sign if specified
        display_sign = (
            sql_structure.display_sign
            if sql_structure.display_sign != 1
            else base_kbi.display_sign
        )

        # Create combined KPI
        combined_kpi = KPI(
            description=f"{base_kbi.description} - {sql_structure.description}",
            formula=formula,
            filters=combined_filters,
            display_sign=display_sign,
            technical_name=combined_name,
            source_table=source_table,
            aggregation_type=aggregation_type,
            weight_column=base_kbi.weight_column,
            target_column=base_kbi.target_column,
            percentile=base_kbi.percentile,
            exceptions=base_kbi.exceptions,
            exception_aggregation=base_kbi.exception_aggregation,
            fields_for_exception_aggregation=base_kbi.fields_for_exception_aggregation,
            fields_for_constant_selection=base_kbi.fields_for_constant_selection,
        )

        return combined_kpi

    def _resolve_structure_formula_in_sql(
        self,
        sql_measure: SQLMeasure,
        sql_structure: SQLStructure,
        all_sql_structures: Dict[str, SQLStructure],
        base_kbi: KPI,
        definition: KPIDefinition,
    ) -> SQLMeasure:
        """Resolve structure formula references in SQL context"""
        if not sql_structure.formula:
            return sql_measure

        base_name = base_kbi.technical_name or self._generate_technical_name(
            base_kbi.description
        )
        formula = sql_structure.formula

        # Find structure references in parentheses (same as DAX processor)
        pattern = r"\(\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\)"

        def replace_reference(match: re.Match[str]) -> str:
            struct_ref = match.group(1).strip()
            if struct_ref in all_sql_structures:
                # In SQL context, we'll create subquery references or CTEs
                return f"({base_name}_{struct_ref})"
            else:
                return match.group(0)

        resolved_formula = re.sub(pattern, replace_reference, formula)

        # Update SQL expression to use resolved formula
        # This is a simplified approach - in practice, you'd want to build proper subqueries or CTEs
        sql_measure.sql_expression = resolved_formula

        # Mark as calculated expression
        sql_measure.aggregation_type = (
            SQLAggregationType.SUM
        )  # Will be wrapped in calculation logic

        return sql_measure

    def _map_to_sql_aggregation_type(
        self, dax_agg_type: Optional[str]
    ) -> SQLAggregationType:
        """Map DAX aggregation type to SQL aggregation type"""
        if not dax_agg_type:
            return SQLAggregationType.SUM

        mapping = {
            "SUM": SQLAggregationType.SUM,
            "COUNT": SQLAggregationType.COUNT,
            "COUNTROWS": SQLAggregationType.COUNT,
            "AVERAGE": SQLAggregationType.AVG,
            "MIN": SQLAggregationType.MIN,
            "MAX": SQLAggregationType.MAX,
            "DISTINCTCOUNT": SQLAggregationType.COUNT_DISTINCT,
            "CALCULATED": SQLAggregationType.SUM,  # Will be handled specially
        }

        return mapping.get(dax_agg_type.upper(), SQLAggregationType.SUM)

    def _is_simple_column_reference(self, formula: str) -> bool:
        """Check if formula is a simple column reference"""
        if not formula:
            return False

        pattern = r"^[a-zA-Z_][a-zA-Z0-9_]*$"
        return bool(re.match(pattern, formula.strip()))

    def _generate_technical_name(self, description: str) -> str:
        """Generate technical name from description"""
        if not description:
            return "unnamed_measure"

        # Convert to lowercase, replace spaces with underscores, remove special chars
        name = re.sub(r"[^a-zA-Z0-9\s]", "", description.lower())
        name = re.sub(r"\s+", "_", name.strip())
        return name or "unnamed_measure"
