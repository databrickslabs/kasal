/**
 * Defaults and pure rules of the Databricks settings page.
 */

import type { DatabricksConfig } from '../../../../api/databricks/DatabricksService';
import { MemoryBackendType } from '../../../../types/config/memoryBackend';

/** Tool ID 36 is DatabricksKnowledgeSearchTool. */
export const DATABRICKS_KNOWLEDGE_SEARCH_TOOL_ID = 36;

export const DEFAULT_DATABRICKS_CONFIG: DatabricksConfig = {
  workspace_url: '',
  warehouse_id: '',
  catalog: '',
  schema: '',

  enabled: false,

  // AI Gateway configuration
  ai_gateway_enabled: false,

  // Volume configuration fields
  volume_enabled: false,
  volume_path: 'main.default.task_outputs',
  volume_file_format: 'json',
  volume_create_date_dirs: true,
  // Knowledge source volume configuration
  knowledge_volume_enabled: false,
  knowledge_volume_path: 'main.default.knowledge',
  knowledge_chunk_size: 1000,
  knowledge_chunk_overlap: 200,
};

/** Labels of the connection fields an enabled, self-managed config still lacks. */
export function missingRequiredFields(config: DatabricksConfig): string[] {
  // If Databricks is enabled, validate all required fields
  if (!config.enabled || config.installation_managed) return [];
  const requiredFields = {
    'Warehouse ID': config.warehouse_id?.trim(),
    'Catalog': config.catalog?.trim(),
    'Schema': config.schema?.trim(),
  };
  return Object.entries(requiredFields)
    .filter(([, value]) => !value)
    .map(([field]) => field);
}

/**
 * Whether the knowledge search tool should be on: Databricks enabled, a
 * knowledge volume (or Lakebase) in use, and a knowledge-capable memory backend.
 * Returned as the raw `&&` chain, exactly as it is compared to the tool state.
 */
export const knowledgeToolWanted = (config: DatabricksConfig, memoryConfigured: boolean) =>
  config.enabled && (config.lakebase_managed || config.knowledge_volume_enabled) && memoryConfigured;

/** Why the knowledge volume switch is disabled, or '' when it is available. */
export function knowledgeSwitchTooltip(memoryConfigured: boolean, backendType: MemoryBackendType | null): string {
  if (memoryConfigured) return '';
  const reason = backendType === MemoryBackendType.DEFAULT
    ? 'The default (ChromaDB) backend does not support knowledge sources.'
    : 'Configure and initialize a Lakebase memory backend first.';
  return `Knowledge sources require a Lakebase memory backend. ${reason}`;
}

/** A dotted `catalog.schema.volume` as its `/Volumes/...` path segment. */
export const volumeSegments = (dotted: string): string => dotted.replace(/\./g, '/');
