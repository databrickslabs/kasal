/**
 * Config shape and pure helpers of the Genie Space Generator selector.
 */

export interface GenieSpaceConfig {
  space_title?: string;
  catalog?: string;
  schema_name?: string;
  warehouse_id?: string;
  databricks_host?: string;
  additional_tables?: string;
  text_instructions?: string;
  join_specs_json?: string;
  sample_questions?: string;
  sql_expressions_json?: string;
  sql_measures_json?: string;
  sql_filters_json?: string;
  example_sqls_json?: string;
  [key: string]: string | undefined;
}

export interface JoinSpec {
  left_table: string;
  right_table: string;
  join_condition: string;
}

export interface SqlSnippet {
  display_name: string;
  sql: string;
}

export interface SqlMeasure {
  display_name: string;
  sql: string;
  instruction: string;
}

export interface ExampleSql {
  question: string;
  sql: string;
}

export interface WarehouseOption {
  id: string;
  name: string;
  state: string;
}

/** Config fields stored as a JSON-encoded list, each edited as a list of cards. */
export type GenieListField =
  | 'join_specs_json'
  | 'sql_expressions_json'
  | 'sql_measures_json'
  | 'sql_filters_json'
  | 'example_sqls_json';

/** Keys a loaded Genie Space config JSON may set. */
const JSON_FIELDS: readonly (keyof GenieSpaceConfig)[] = [
  'space_title', 'catalog', 'schema_name', 'warehouse_id', 'databricks_host',
  'additional_tables', 'text_instructions', 'sample_questions',
  'join_specs_json', 'sql_expressions_json', 'sql_measures_json',
  'sql_filters_json', 'example_sqls_json',
];

/** A JSON-encoded list field, or an empty list when it is unset or invalid. */
export function parseJsonList<T>(json: string | undefined): T[] {
  try {
    return json ? JSON.parse(json) : [];
  } catch {
    return [];
  }
}

/** `value` with every known, non-empty string key of a loaded JSON config applied. */
export function mergeJsonConfig(value: GenieSpaceConfig, parsed: Record<string, unknown>): GenieSpaceConfig {
  const merged: GenieSpaceConfig = { ...value };
  for (const f of JSON_FIELDS) {
    if (f in parsed && typeof parsed[f] === 'string' && (parsed[f] as string) !== '') {
      merged[f] = parsed[f] as string;
    }
  }
  return merged;
}

/** How many known keys of a loaded JSON config hold a string (empty strings included). */
export function countAppliedFields(parsed: Record<string, unknown>): number {
  return JSON_FIELDS.filter((f) => f in parsed && typeof parsed[f] === 'string').length;
}

/** "N field(s)" for the load-confirmation messages. */
export const fieldCount = (n: number): string => `${n} field${n !== 1 ? 's' : ''}`;

/** The options whose name contains `search`, case-insensitively; all of them for an empty search. */
export const filterBySearch = (options: readonly string[], search: string): readonly string[] =>
  search ? options.filter((o) => o.toLowerCase().includes(search.toLowerCase())) : options;

/** Accordion title suffix: the item count, or "(optional)" while the list is empty. */
export const countSuffix = (n: number): string => (n > 0 ? ` (${n})` : ' (optional)');
