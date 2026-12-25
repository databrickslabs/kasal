import React, { useState } from 'react';
import { DatabricksService } from '../../../../../api/databricks/DatabricksService';
import {
  countAppliedFields,
  fieldCount,
  mergeJsonConfig,
  parseJsonList,
  type ExampleSql,
  type GenieListField,
  type GenieSpaceConfig,
  type JoinSpec,
  type SqlMeasure,
  type SqlSnippet,
  type WarehouseOption
} from './genieSpaceModel';

type ConfigChange = (config: GenieSpaceConfig) => void;

/** One JSON-encoded list field, kept as local state and written back on every edit. */
export interface GenieList<T> {
  items: T[];
  add: (item: T) => void;
  remove: (index: number) => void;
  update: (index: number, key: keyof T, fieldValue: string) => void;
  /** Re-read the list from a config just loaded from JSON (left as is when absent or invalid). */
  syncFrom: (config: GenieSpaceConfig) => void;
}

function useGenieList<T>(value: GenieSpaceConfig, onChange: ConfigChange, field: GenieListField): GenieList<T> {
  const [items, setItems] = useState<T[]>(() => parseJsonList<T>(value[field]));
  const commit = (updated: T[]) => {
    setItems(updated);
    onChange({ ...value, [field]: JSON.stringify(updated) });
  };
  return {
    items,
    add: (item) => commit([...items, item]),
    remove: (index) => commit(items.filter((_, idx) => idx !== index)),
    update: (index, key, fieldValue) =>
      commit(items.map((item, idx) => (idx === index ? { ...item, [key]: fieldValue } : item))),
    syncFrom: (config) => {
      try {
        const json = config[field];
        if (json) setItems(JSON.parse(json));
      } catch { /* */ }
    },
  };
}

export interface GenieLists {
  joinSpecs: GenieList<JoinSpec>;
  sqlExpressions: GenieList<SqlSnippet>;
  sqlMeasures: GenieList<SqlMeasure>;
  sqlFilters: GenieList<SqlSnippet>;
  exampleSqls: GenieList<ExampleSql>;
}

/** The five list editors (join specs, SQL snippets, example queries). */
export function useGenieLists(value: GenieSpaceConfig, onChange: ConfigChange): GenieLists {
  return {
    joinSpecs: useGenieList<JoinSpec>(value, onChange, 'join_specs_json'),
    sqlExpressions: useGenieList<SqlSnippet>(value, onChange, 'sql_expressions_json'),
    sqlMeasures: useGenieList<SqlMeasure>(value, onChange, 'sql_measures_json'),
    sqlFilters: useGenieList<SqlSnippet>(value, onChange, 'sql_filters_json'),
    exampleSqls: useGenieList<ExampleSql>(value, onChange, 'example_sqls_json'),
  };
}

export interface GenieConnection {
  warehouses: WarehouseOption[];
  catalogs: string[];
  schemas: string[];
  connectLoading: boolean;
  connectError: string | null;
  schemaLoading: boolean;
  handleConnect: () => Promise<void>;
  handleCatalogChange: (catalog: string) => Promise<void>;
}

/** Workspace connection: warehouses and catalogs on Connect, schemas per chosen catalog. */
export function useGenieConnection(value: GenieSpaceConfig, onChange: ConfigChange): GenieConnection {
  const [warehouses, setWarehouses] = useState<WarehouseOption[]>([]);
  const [catalogs, setCatalogs] = useState<string[]>([]);
  const [schemas, setSchemas] = useState<string[]>([]);
  const [connectLoading, setConnectLoading] = useState(false);
  const [connectError, setConnectError] = useState<string | null>(null);
  const [schemaLoading, setSchemaLoading] = useState(false);

  const handleConnect = async () => {
    setConnectLoading(true);
    setConnectError(null);
    const host = value.databricks_host || undefined;
    try {
      const [wh, cats] = await Promise.all([
        DatabricksService.listWarehouses(host),
        DatabricksService.listCatalogs(host),
      ]);
      setWarehouses(wh);
      setCatalogs(cats);
      setSchemas([]);
    } catch (err) {
      setConnectError(err instanceof Error ? err.message : 'Connection failed');
    } finally {
      setConnectLoading(false);
    }
  };

  // Catalog change → fetch schemas
  const handleCatalogChange = async (catalog: string) => {
    onChange({ ...value, catalog, schema_name: '' });
    setSchemas([]);
    if (!catalog) return;
    setSchemaLoading(true);
    try {
      const host = value.databricks_host || undefined;
      const schemalist = await DatabricksService.listSchemas(catalog, host);
      setSchemas(schemalist);
    } catch {
      // Non-fatal: user can still type manually
    } finally {
      setSchemaLoading(false);
    }
  };

  return { warehouses, catalogs, schemas, connectLoading, connectError, schemaLoading, handleConnect, handleCatalogChange };
}

export interface GenieJsonLoader {
  jsonTab: number;
  jsonPasteText: string;
  jsonError: string | null;
  jsonSuccess: string | null;
  setJsonPasteText: (text: string) => void;
  handleTabChange: (tab: number) => void;
  handleFileUpload: (event: React.ChangeEvent<HTMLInputElement>) => void;
  handlePasteApply: () => void;
}

/** Load a whole config from an uploaded or pasted JSON document. */
export function useGenieJsonLoader(value: GenieSpaceConfig, onChange: ConfigChange, lists: GenieLists): GenieJsonLoader {
  const [jsonTab, setJsonTab] = useState(0);
  const [jsonPasteText, setJsonPasteText] = useState('');
  const [jsonError, setJsonError] = useState<string | null>(null);
  const [jsonSuccess, setJsonSuccess] = useState<string | null>(null);

  const applyJsonConfig = (parsed: Record<string, unknown>) => {
    const merged = mergeJsonConfig(value, parsed);
    // Sync local sub-states
    Object.values(lists).forEach((list: GenieList<unknown>) => list.syncFrom(merged));
    onChange(merged);
    setJsonError(null);
  };

  const handleFileUpload = (event: React.ChangeEvent<HTMLInputElement>) => {
    const file = event.target.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = (e) => {
      try {
        const parsed = JSON.parse(e.target?.result as string);
        const n = countAppliedFields(parsed);
        applyJsonConfig(parsed);
        setJsonSuccess(`Loaded "${file.name}" — ${fieldCount(n)} applied`);
      } catch {
        setJsonError('Invalid JSON file');
        setJsonSuccess(null);
      }
    };
    reader.readAsText(file);
    event.target.value = '';
  };

  const handlePasteApply = () => {
    try {
      const parsed = JSON.parse(jsonPasteText);
      const n = countAppliedFields(parsed);
      applyJsonConfig(parsed);
      setJsonPasteText('');
      setJsonSuccess(`${fieldCount(n)} applied from pasted JSON`);
    } catch {
      setJsonError('Invalid JSON — check syntax and try again');
      setJsonSuccess(null);
    }
  };

  const handleTabChange = (tab: number) => {
    setJsonTab(tab);
    setJsonError(null);
    setJsonSuccess(null);
  };

  return { jsonTab, jsonPasteText, jsonError, jsonSuccess, setJsonPasteText, handleTabChange, handleFileUpload, handlePasteApply };
}
