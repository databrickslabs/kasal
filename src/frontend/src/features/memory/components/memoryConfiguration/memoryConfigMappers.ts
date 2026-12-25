import { AxiosError } from 'axios';
import type {
  DatabricksMemoryConfig,
  EndpointInfo,
  IndexInfoState,
  SavedConfigInfo,
} from '../../../../types/config/memoryBackend';
import type { IndexInfoResponse, VerifiedResources } from './types';

type SavedEndpoints = NonNullable<SavedConfigInfo['endpoints']>;

/** Maps a persisted Databricks backend config onto the UI's saved-config shape. */
export const savedConfigFromDatabricks = (
  config: DatabricksMemoryConfig,
  backendId?: string,
): SavedConfigInfo => ({
  backend_id: backendId,
  workspace_url: config.workspace_url,
  catalog: config.catalog || 'ml',
  schema: config.schema || 'agents',
  endpoints: {
    memory: config.endpoint_name ? { name: config.endpoint_name } : undefined,
    document: config.document_endpoint_name ? { name: config.document_endpoint_name } : undefined,
  },
  indexes: {
    unified: config.memory_index ? { name: config.memory_index } : undefined,
    document: config.document_index ? { name: config.document_index } : undefined,
  },
});

/** Request body for PUT /memory-backend/configs/{id} built from the saved Databricks config. */
export const buildDatabricksUpdatePayload = (updatedConfig: SavedConfigInfo) => ({
  databricks_config: {
    workspace_url: updatedConfig.workspace_url,
    catalog: updatedConfig.catalog,
    schema: updatedConfig.schema,
    endpoint_name: updatedConfig.endpoints?.memory?.name || null,
    document_endpoint_name: updatedConfig.endpoints?.document?.name || null,
    memory_index: updatedConfig.indexes?.unified?.name || null,
    document_index: updatedConfig.indexes?.document?.name || null,
    auth_type: 'default',
    embedding_dimension: 1024,
  },
});

const toEndpointStatus = (name: string, endpoints: Record<string, EndpointInfo>): EndpointInfo => {
  const info = endpoints[name];
  if (!info) {
    // Endpoint doesn't exist in Databricks
    return { name, state: 'NOT_FOUND', ready: false, can_delete_indexes: false };
  }
  return {
    name: info.name,
    state: info.state || 'UNKNOWN',
    ready: info.ready || false,
    can_delete_indexes: info.state === 'ONLINE',
  };
};

/** Endpoint status map keyed by slot ("memory" / "document") from the verified resources. */
export const buildEndpointStatuses = (
  verified: VerifiedResources,
  endpoints: SavedEndpoints,
): Record<string, EndpointInfo> => {
  const statuses: Record<string, EndpointInfo> = {};
  if (endpoints.memory?.name) {
    statuses.memory = toEndpointStatus(endpoints.memory.name, verified.endpoints);
  }
  if (endpoints.document?.name) {
    statuses.document = toEndpointStatus(endpoints.document.name, verified.endpoints);
  }
  return statuses;
};

/**
 * Drops any saved endpoint/index that Databricks no longer reports. Returns the
 * reconciled copy and whether anything was removed.
 */
export const reconcileSavedConfig = (
  savedConfig: SavedConfigInfo,
  resources: VerifiedResources,
): { updatedConfig: SavedConfigInfo; hasChanges: boolean } => {
  const updatedConfig = { ...savedConfig };
  let hasChanges = false;

  console.log('Checking endpoints against verified resources:');
  console.log('Verified endpoints:', resources.endpoints);
  console.log('Saved endpoints:', savedConfig.endpoints);

  if (savedConfig.endpoints?.memory) {
    console.log(`Checking memory endpoint: ${savedConfig.endpoints.memory.name}`);
    if (!resources.endpoints[savedConfig.endpoints.memory.name]) {
      console.log('Memory endpoint not found in Databricks, removing from config');
      updatedConfig.endpoints = { ...updatedConfig.endpoints, memory: undefined };
      hasChanges = true;
    }
  }
  if (savedConfig.endpoints?.document) {
    console.log(`Checking document endpoint: ${savedConfig.endpoints.document.name}`);
    if (!resources.endpoints[savedConfig.endpoints.document.name]) {
      console.log('Document endpoint not found in Databricks, removing from config');
      updatedConfig.endpoints = { ...updatedConfig.endpoints, document: undefined };
      hasChanges = true;
    }
  }

  console.log('Checking indexes against verified resources:');
  console.log('Verified indexes:', resources.indexes);
  console.log('Saved indexes:', savedConfig.indexes);

  if (savedConfig.indexes?.unified) {
    console.log(`Checking unified memory index: ${savedConfig.indexes.unified.name}`);
    if (!resources.indexes[savedConfig.indexes.unified.name]) {
      console.log('Unified memory index not found in Databricks, removing from config');
      updatedConfig.indexes = { ...updatedConfig.indexes, unified: undefined };
      hasChanges = true;
    }
  }
  if (savedConfig.indexes?.document) {
    console.log(`Checking document index: ${savedConfig.indexes.document.name}`);
    if (!resources.indexes[savedConfig.indexes.document.name]) {
      console.log('Document index not found in Databricks, removing from config');
      updatedConfig.indexes = { ...updatedConfig.indexes, document: undefined };
      hasChanges = true;
    }
  }

  return { updatedConfig, hasChanges };
};

export const indexInfoFromResponse = (data: IndexInfoResponse): IndexInfoState => ({
  doc_count: data.doc_count || 0,
  loading: false,
  status: data.status || 'UNKNOWN',
  ready: data.ready || false,
  index_type: data.index_type || 'UNKNOWN',
});

/** Index info for a non-success response; "not found" wording maps to NOT_FOUND. */
export const indexInfoFromFailure = (message: string | undefined): IndexInfoState => {
  const lowered = message?.toLowerCase() ?? '';
  const isNotFound = lowered.includes('not found') || lowered.includes('does not exist');
  return {
    doc_count: 0,
    loading: false,
    error: message,
    status: isNotFound ? 'NOT_FOUND' : 'ERROR',
    ready: false,
    index_type: 'DELETED',
  };
};

export const indexInfoFromError = (error: unknown): IndexInfoState => {
  const is404 = error instanceof AxiosError && error.response?.status === 404;
  const errorMessage = error instanceof AxiosError
    ? (error.response?.data?.detail || error.message)
    : 'Failed to fetch index info';
  return {
    doc_count: 0,
    loading: false,
    error: errorMessage,
    status: is404 ? 'NOT_FOUND' : 'ERROR',
    ready: false,
    index_type: is404 ? 'DELETED' : 'UNKNOWN',
  };
};

export type InstanceChipColor = 'success' | 'warning' | 'error' | 'default';

export const instanceStateColor = (state: string): InstanceChipColor => {
  if (state === 'ACTIVE' || state === 'AVAILABLE' || state === 'RUNNING') return 'success';
  if (state === 'STOPPED' || state === 'STOPPING') return 'warning';
  if (state === 'ERROR' || state === 'FAILED') return 'error';
  return 'default';
};

export const isAxiosNotFound = (error: unknown): boolean =>
  error instanceof AxiosError && error.response?.status === 404;
