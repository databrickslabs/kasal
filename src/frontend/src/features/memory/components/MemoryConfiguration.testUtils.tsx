/**
 * Shared mocks, fixtures and helpers for the MemoryConfiguration test files.
 *
 * Each test file registers the module mocks with
 * `vi.mock(path, async () => (await import('./MemoryConfiguration.testUtils')).xxxModule())`.
 * This module must not import MemoryConfiguration itself: the factories load it
 * while MemoryConfiguration's imports resolve.
 */
import React from 'react';
// The DOM matchers the helpers assert with (setupTests registers them for test files).
import '@testing-library/jest-dom/vitest';
import { vi, expect } from 'vitest';
import { render, screen, waitFor, cleanup } from '@testing-library/react';
import { ThemeProvider, createTheme } from '@mui/material/styles';
import { AxiosError } from 'axios';

// ---------------------------------------------------------------------------
// Shared mock references
// ---------------------------------------------------------------------------

export const mockApiClient = {
  get: vi.fn().mockResolvedValue({ data: {} }),
  put: vi.fn().mockResolvedValue({ data: {} }),
  post: vi.fn().mockResolvedValue({ data: {} }),
  delete: vi.fn().mockResolvedValue({ data: {} }),
};
export const mockUpdateConfig = vi.fn();
export const mockMBService = {
  switchToDisabledMode: vi.fn().mockResolvedValue({ id: '1', backend_type: 'default' }),
  getLakebaseTableStats: vi.fn().mockResolvedValue({}),
  testLakebaseConnection: vi.fn().mockResolvedValue({ success: true, message: 'Connected' }),
  initializeLakebaseTables: vi.fn().mockResolvedValue({ success: true, message: 'Tables created' }),
  saveDefaultConfig: vi.fn().mockResolvedValue({ success: true, backend_id: 'b1', message: 'ok' }),
};
export const capturedProps = { current: {} as Record<string, Record<string, unknown>> };

// ---------------------------------------------------------------------------
// Module factories
// ---------------------------------------------------------------------------

export const apiClientModule = () => ({
  apiClient: mockApiClient,
});

export const memoryBackendStoreModule = () => ({
  // Support both the no-arg destructure (MemoryConfiguration) and the
  // selector form used by MemoryTuningPanel (state => state.updateCognitiveConfig).
  useMemoryBackendStore: (selector?: (state: unknown) => unknown) => {
    const state = {
      updateConfig: mockUpdateConfig,
      updateCognitiveConfig: vi.fn(),
      config: { cognitive_config: {} },
    };
    return selector ? selector(state) : state;
  },
  useMemoryTuningConfig: () => ({}),
});

export const memoryBackendServiceModule = () => ({
  MemoryBackendService: mockMBService,
});

// MemoryTuningPanel (rendered inside this component) fetches enabled models;
// stub it so the model dropdown resolves deterministically without real API churn.
export const modelServiceModule = () => ({
  ModelService: {
    getInstance: () => ({
      getActiveModels: vi.fn().mockResolvedValue({}),
      getActiveModelsSync: vi.fn().mockReturnValue({}),
    }),
  },
});

// Child component mock – captures props for callback testing.
export const memoryRecordsBrowserModule = () => ({
  MemoryRecordsBrowser: (props: Record<string, unknown>) => {
    capturedProps.current.MemoryRecordsBrowser = props;
    return <div data-testid="memory-records-browser" data-open={String(props.open)} />;
  },
});

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const theme = createTheme();

export const makeRenderComponent = (MemoryConfiguration: React.ComponentType) => () =>
  render(
    <ThemeProvider theme={theme}>
      <MemoryConfiguration />
    </ThemeProvider>,
  );

export async function waitForLoaded() {
  await waitFor(() => {
    expect(screen.queryByText('Loading memory configuration...')).not.toBeInTheDocument();
  });
}

export function paginatedInstances(
  items: Array<{ name: string; state: string; type?: string; capacity?: string; read_write_dns?: string }>,
  opts: { page?: number; total_pages?: number; has_more?: boolean } = {},
) {
  return {
    data: {
      items,
      total: items.length,
      page: opts.page ?? 1,
      page_size: 30,
      total_pages: opts.total_pages ?? 1,
      has_more: opts.has_more ?? false,
    },
  };
}

/** The options the component passes to `apiClient.get`. */
type ApiGetOptions = { params?: Record<string, unknown> };

/** Answers one `apiClient.get` URL; return a rejected promise to fail the call. */
export type ApiGetRoute = (opts?: ApiGetOptions) => unknown;

/**
 * Answer `apiClient.get` from a route table. An exact URL wins, then a key
 * ending in `*` whose prefix the URL starts with; any other URL gets `{ data: {} }`.
 */
export function routeApiGet(routes: Record<string, ApiGetRoute>): void {
  mockApiClient.get.mockImplementation((url: string, opts?: ApiGetOptions) => {
    const route = routes[url] ?? prefixRoute(routes, url);
    return Promise.resolve(route ? route(opts) : { data: {} });
  });
}

function prefixRoute(routes: Record<string, ApiGetRoute>, url: string): ApiGetRoute | undefined {
  const key = Object.keys(routes).find((k) => k.endsWith('*') && url.startsWith(k.slice(0, -1)));
  return key === undefined ? undefined : routes[key];
}

/** The workspace host the component reads from `/databricks/environment`. */
export const environmentResponse: ApiGetRoute = () => ({ data: { databricks_host: 'https://test.databricks.com' } });

/** What the component reads on mount when nothing is saved: no default config, the host, no configs. */
export function nothingSavedRoutes(): Record<string, ApiGetRoute> {
  return {
    '/memory-backend/configs/default': () => ({ data: {} }),
    '/databricks/environment': environmentResponse,
    '/memory-backend/configs': () => ({ data: [] }),
  };
}

/**
 * Mock responses for a full Databricks config scenario.
 *
 * CrewAI 1.10+ memory: a single `memory_index` replaces the
 * legacy short_term/long_term/entity indexes. The saved config maps
 * `memory_index` → `indexes.unified` and `document_index` → `indexes.document`.
 */
export function setupDatabricksMocks(overrides?: { verifyMissing?: string[]; indexInfoError?: boolean }) {
  const missing = overrides?.verifyMissing || [];
  routeApiGet({
    '/memory-backend/configs/default': () => ({
      data: {
        id: 'db-123',
        backend_type: 'databricks',
        databricks_config: {
          workspace_url: 'https://test.databricks.com',
          catalog: 'ml',
          schema: 'agents',
          endpoint_name: 'mem-ep',
          document_endpoint_name: 'doc-ep',
          memory_index: 'ml.agents.mem',
          document_index: 'ml.agents.doc',
        },
      },
    }),
    '/databricks/environment': environmentResponse,
    '/memory-backend/databricks/verify-resources': () => verifyResourcesResponse(missing),
    '/memory-backend/databricks/index-info': () =>
      overrides?.indexInfoError
        ? { data: { success: false, message: 'Index not found' } }
        : { data: { success: true, doc_count: 10, status: 'ONLINE', ready: true, index_type: 'DELTA_SYNC' } },
    '/memory-backend/configs/*': () => ({ data: { id: 'db-123', databricks_config: { embedding_dimension: 1024 } } }),
    '/database-management/lakebase/instances': () => paginatedInstances([]),
  });
}

/** The verify-resources answer: every endpoint and index is ONLINE except the `missing` names. */
function verifyResourcesResponse(missing: string[]) {
  const present = (names: string[], describe: (name: string) => unknown) =>
    Object.fromEntries(names.filter((name) => !missing.includes(name)).map((name) => [name, describe(name)]));
  return {
    data: {
      success: true,
      resources: {
        endpoints: present(['mem-ep', 'doc-ep'], (name) => ({ name, state: 'ONLINE', ready: true })),
        indexes: present(['ml.agents.mem', 'ml.agents.doc'], (name) => ({ name, status: 'ONLINE' })),
      },
    },
  };
}

export function setupLakebaseMocks(opts?: { tablesInitialized?: boolean; withStats?: boolean }) {
  const lakebaseConfig: Record<string, unknown> = {
    instance_name: 'my-instance',
    embedding_dimension: 1024,
    memory_table: 'crew_memory',
    tables_initialized: opts?.tablesInitialized ?? false,
  };
  if (opts?.withStats) {
    // Memory uses a single `crew_memory` table.
    mockMBService.getLakebaseTableStats.mockResolvedValue({
      memory: { table_name: 'crew_memory', exists: true, row_count: 18 },
    });
  }
  routeApiGet({
    '/memory-backend/configs/default': () => ({
      data: { id: 'lb-existing', backend_type: 'lakebase', lakebase_config: lakebaseConfig },
    }),
    '/databricks/environment': environmentResponse,
    '/database-management/lakebase/instances': () => paginatedInstances([
      { name: 'my-instance', state: 'ACTIVE', type: 'provisioned' },
      { name: 'auto-instance', state: 'AVAILABLE', type: 'autoscaling' },
    ]),
    '/memory-backend/configs': () => ({ data: [] }),
  });
}

export function makeAxios404(): AxiosError {
  const err = new AxiosError('Not found', '404', undefined, undefined, {
    status: 404, data: { detail: 'Not found' }, statusText: 'Not Found', headers: {}, config: {} as never,
  } as never);
  return err;
}

/** Default mocks before each test: no existing config. */
export async function resetMocks() {
  // Drain any still-pending async work from the previous test (e.g. a late
  // updateBackendConfiguration PUT whose verify→detect→PUT chain outlives the
  // test) BEFORE clearing mocks, so it can't bleed into this test's call
  // assertions. Several cycles cover the multi-await chain.
  for (let i = 0; i < 5; i++) {
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  vi.clearAllMocks();
  capturedProps.current = {};
  vi.spyOn(window, 'confirm').mockReturnValue(true);
  vi.spyOn(window, 'alert').mockImplementation(() => {});

  routeApiGet({
    ...nothingSavedRoutes(),
    '/database-management/lakebase/instances': () => paginatedInstances([]),
  });
}

/**
 * Unmount components between tests so a prior test's still-mounted component
 * can't react to the next test's mock changes (was leaking a stray PUT).
 */
export function unmountAndRestore() {
  cleanup();
  vi.restoreAllMocks();
}
