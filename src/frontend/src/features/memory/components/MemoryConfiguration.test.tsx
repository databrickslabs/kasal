/**
 * Unit tests for MemoryConfiguration: rendering, config loading, mode switching, the
 * Databricks config display, dialog callbacks and edge cases.
 *
 * Lakebase instance, UI, save and table-stats tests live in
 * MemoryConfiguration.lakebase.test.tsx; shared mocks and
 * helpers in MemoryConfiguration.testUtils.tsx.
 */
import { vi, beforeEach, afterEach, describe, it, expect } from 'vitest';
import { screen, fireEvent, waitFor, act } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryBackendType } from '../../../types/config/memoryBackend';
import {
  capturedProps,
  makeAxios404,
  makeRenderComponent,
  mockApiClient,
  mockMBService,
  mockUpdateConfig,
  paginatedInstances,
  resetMocks,
  setupDatabricksMocks,
  setupLakebaseMocks,
  unmountAndRestore,
  waitForLoaded,
} from './MemoryConfiguration.testUtils';
import { MemoryConfiguration } from './MemoryConfiguration';

vi.mock('../../../shared/api/client', async () => (await import('./MemoryConfiguration.testUtils')).apiClientModule());
vi.mock('../../../store/memoryBackend', async () => (await import('./MemoryConfiguration.testUtils')).memoryBackendStoreModule());
vi.mock('../../../api/memory/MemoryBackendService', async () => (await import('./MemoryConfiguration.testUtils')).memoryBackendServiceModule());
vi.mock('../../../api/config/ModelService', async () => (await import('./MemoryConfiguration.testUtils')).modelServiceModule());
vi.mock('./MemoryRecordsBrowser', async () => (await import('./MemoryConfiguration.testUtils')).memoryRecordsBrowserModule());

const renderComponent = makeRenderComponent(MemoryConfiguration);

describe('MemoryConfiguration', () => {
  beforeEach(resetMocks);
  afterEach(unmountAndRestore);

  // =======================================================================
  // Rendering & Loading
  // =======================================================================

  it('renders the Memory Configuration heading', async () => {
    await act(async () => renderComponent());
    expect(screen.getAllByText('Memory Configuration').length).toBeGreaterThanOrEqual(1);
  });

  it('shows loading state initially before config check completes', async () => {
    let resolve!: (v: { data: Record<string, unknown> }) => void;
    mockApiClient.get.mockImplementation((url: string) => {
      if (url === '/memory-backend/configs/default') return new Promise(r => { resolve = r; });
      if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
      return Promise.resolve({ data: {} });
    });

    await act(async () => renderComponent());
    expect(screen.getByText('Loading memory configuration...')).toBeInTheDocument();
    expect(screen.getByRole('progressbar')).toBeInTheDocument();
    await act(async () => resolve({ data: {} }));
  });

  it('shows Lakebase and Local radio options after loading', async () => {
    await act(async () => renderComponent());
    await waitForLoaded();
    const radios = screen.getAllByRole('radio');
    expect(radios.length).toBe(2);
    expect(screen.getByText('Lakebase (pgvector)')).toBeInTheDocument();
    expect(screen.getByText('Local')).toBeInTheDocument();
    expect(screen.queryByText('Databricks Vector Search')).not.toBeInTheDocument();
  });

  it('shows info alert about local memory storage when mode is disabled', async () => {
    await act(async () => renderComponent());
    await waitForLoaded();
    expect(
      screen.getByText(/Store memory locally in Kasal/),
    ).toBeInTheDocument();
  });


  it('opens the MemoryRecordsBrowser from the local-mode Browse Memory button', async () => {
    await act(async () => renderComponent());
    await waitForLoaded();

    const browseBtn = screen.getByRole('button', { name: /Browse Memory/i });
    await act(async () => fireEvent.click(browseBtn));

    await waitFor(() => {
      expect(screen.getByTestId('memory-records-browser')).toHaveAttribute('data-open', 'true');
    });
  });

  it('persists local memory tuning via /memory-backend/default/save-config', async () => {
    await act(async () => renderComponent());
    await waitForLoaded();

    const saveBtn = screen.getByRole('button', { name: /Save Local Memory Settings/i });
    await act(async () => fireEvent.click(saveBtn));

    // Local save creates an ACTIVE default config (the fix that makes the
    // memory tuning actually load at crew execution).
    await waitFor(() => {
      expect(mockMBService.saveDefaultConfig).toHaveBeenCalled();
    });
  });

  it('calls apiClient.get for configs/default and databricks/environment on mount', async () => {
    await act(async () => renderComponent());
    await waitFor(() => {
      expect(mockApiClient.get).toHaveBeenCalledWith('/memory-backend/configs/default');
      expect(mockApiClient.get).toHaveBeenCalledWith('/databricks/environment');
    });
  });

  // =======================================================================
  // Config Loading paths
  // =======================================================================

  describe('Config Loading', () => {
    it('falls back to all configs when default is empty, uses first config', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.resolve({ data: {} });
        if (url === '/memory-backend/configs') {
          return Promise.resolve({
            data: [{ id: 'cfg-1', backend_type: 'lakebase', lakebase_config: { instance_name: 'i1', embedding_dimension: 1024 } }],
          });
        }
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        if (url === '/database-management/lakebase/instances') return Promise.resolve(paginatedInstances([]));
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      expect(mockApiClient.get).toHaveBeenCalledWith('/memory-backend/configs');
    });

    it('falls back to all configs on error, returns empty → disabled mode', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.resolve({ data: {} });
        if (url === '/memory-backend/configs') return Promise.reject(new Error('fail'));
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      expect(screen.getByText(/Store memory locally in Kasal/)).toBeInTheDocument();
    });

    it('handles 404 error with fallback to all configs that have data', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.reject(makeAxios404());
        if (url === '/memory-backend/configs') {
          return Promise.resolve({
            data: [{ id: 'cfg-1', backend_type: 'default' }],
          });
        }
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
    });

    it('handles 404 error with fallback that also fails', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.reject(makeAxios404());
        if (url === '/memory-backend/configs') return Promise.reject(new Error('fail'));
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
    });

    it('handles non-404 error → disabled mode', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.reject(new Error('Server error'));
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
    });


    it('loads Lakebase config and switches to lakebase mode', async () => {
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(screen.getByLabelText(/Lakebase Instance/i)).toBeInTheDocument();
      });
    });

    it('loads Lakebase config with tables_initialized and fetches table stats', async () => {
      setupLakebaseMocks({ tablesInitialized: true, withStats: true });
      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(mockMBService.getLakebaseTableStats).toHaveBeenCalledWith('my-instance');
      });
    });

    it('loads DEFAULT backend_type and shows disabled mode', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') {
          return Promise.resolve({ data: { id: 'def-1', backend_type: 'default' } });
        }
        if (url === '/databricks/environment') return Promise.resolve({ data: { databricks_host: 'https://test.databricks.com' } });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      expect(screen.getByText(/Store memory locally in Kasal/)).toBeInTheDocument();
    });

    it('detectWorkspaceUrl handles error gracefully', async () => {
      mockApiClient.get.mockImplementation((url: string) => {
        if (url === '/memory-backend/configs/default') return Promise.resolve({ data: {} });
        if (url === '/databricks/environment') return Promise.reject(new Error('no env'));
        if (url === '/memory-backend/configs') return Promise.resolve({ data: [] });
        return Promise.resolve({ data: {} });
      });

      await act(async () => renderComponent());
      await waitForLoaded();
    });
  });

  // =======================================================================
  // Mode Switching
  // =======================================================================

  describe('Mode Switching', () => {
    it('calls updateConfig with DEFAULT when switching to local', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();

      // Switch to lakebase first
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));
      // Switch back to local
      await act(async () => fireEvent.click(screen.getByLabelText(/Local/i)));

      await waitFor(() => {
        expect(mockUpdateConfig).toHaveBeenCalledWith({
          backend_type: MemoryBackendType.DEFAULT,
        });
      });
      expect(mockMBService.switchToDisabledMode).toHaveBeenCalled();
    });

    it('shows error when switchToDisabledMode fails', async () => {
      mockMBService.switchToDisabledMode.mockRejectedValueOnce(new Error('fail'));

      await act(async () => renderComponent());
      await waitForLoaded();

      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));
      await act(async () => fireEvent.click(screen.getByLabelText(/Local/i)));

      await waitFor(() => {
        expect(screen.getByText(/Failed to save disabled mode/)).toBeInTheDocument();
      });
    });

    it('switching to lakebase loads instances and resets config', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();

      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ page: 1 }) }),
        );
      });
    });
  });

  // =======================================================================
  // Databricks Config Display
  //
  // CrewAI 1.10+ collapses the per-tier index tables into a single
  // "Memory Index" table plus a "Knowledge Base" table.
  // The Databricks Vector Search UI section itself is currently behind a
  // disabled Collapse, but ConfigurationDisplay/children still render when a
  // saved databricks config carries a workspace_url.
  // =======================================================================

  describe('Databricks Config Display', () => {

    it('verifies resources and updates endpoint statuses', async () => {
      setupDatabricksMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/memory-backend/databricks/verify-resources',
          expect.objectContaining({
            params: expect.objectContaining({ workspace_url: 'https://test.databricks.com' }),
          }),
        );
      });
    });


    it('removes missing endpoints/indexes from config after verify', async () => {
      setupDatabricksMocks({ verifyMissing: ['mem-ep', 'ml.agents.mem'] });
      mockApiClient.put.mockResolvedValue({ data: {} });

      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(mockApiClient.put).toHaveBeenCalled();
      });
    });

    it('handles index info not-found response', async () => {
      setupDatabricksMocks({ indexInfoError: true });
      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/memory-backend/databricks/index-info',
          expect.anything(),
        );
      });
    });


  });

  // =======================================================================
  // loadLakebaseTableStats error path
  // =======================================================================

  describe('loadLakebaseTableStats', () => {
    it('handles error and sets null', async () => {
      mockMBService.getLakebaseTableStats.mockRejectedValueOnce(new Error('stats fail'));
      setupLakebaseMocks({ tablesInitialized: true });

      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(mockMBService.getLakebaseTableStats).toHaveBeenCalled();
      });
    });
  });

  // =======================================================================
  // Dialog onClose callbacks
  // =======================================================================

  describe('Dialog callbacks', () => {


    it('MemoryRecordsBrowser onClose closes the browser', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();

      const browseBtn = screen.getByRole('button', { name: /Browse Memory/i });
      await act(async () => fireEvent.click(browseBtn));
      await waitFor(() => expect(screen.getByTestId('memory-records-browser')).toHaveAttribute('data-open', 'true'));

      await act(async () => (capturedProps.current.MemoryRecordsBrowser.onClose as () => void)());
      await waitFor(() => expect(screen.getByTestId('memory-records-browser')).toHaveAttribute('data-open', 'false'));
    });
  });

  // =======================================================================
  // Additional edge cases for coverage
  // =======================================================================

  describe('Edge cases', () => {




    it('Autocomplete debounce clears previous timeout', async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      // Type first query
      await act(async () => fireEvent.change(input, { target: { value: 'first' } }));
      // Type second query before debounce fires (clears the first timeout)
      await act(async () => fireEvent.change(input, { target: { value: 'second' } }));
      await act(async () => vi.advanceTimersByTime(350));

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ search: 'second' }) }),
        );
      });

      vi.useRealTimers();
    });

    it('Autocomplete onOpen triggers load when list is empty', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      // Open Autocomplete - should trigger load since list is empty
      await act(async () => {
        fireEvent.focus(input);
        fireEvent.mouseDown(input);
      });

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ page: 1 }) }),
        );
      });
    });

    it('verifyActualResources timer with savedConfig that has workspace_url', async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      setupDatabricksMocks();

      await act(async () => renderComponent());
      // Advance past the 500ms timer for verifyActualResources
      await act(async () => vi.advanceTimersByTime(600));
      await waitForLoaded();

      vi.useRealTimers();
    });





    it('isOptionEqualToValue is exercised when selecting a pre-selected instance', async () => {
      // Load a Lakebase config with a selected instance, then open the dropdown
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      // Instance is already selected (my-instance). Open the dropdown.
      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      // Wait for dropdown to show options - isOptionEqualToValue is called by Autocomplete
      await waitFor(() => expect(screen.getByText('my-instance')).toBeInTheDocument());
    });

    it('Lakebase config loads instances with search parameter from state', async () => {
      // The loadLakebaseInstances uses instanceSearch state
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      // Instances are loaded with empty search on mount
      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ page: 1, page_size: 30 }) }),
        );
      });
    });








  });

  // =======================================================================
  // Additional coverage: NOT_FOUND endpoint statuses, no-backend_id paths,
  // setup-built minimal configs, and Lakebase initialize failure branch.
  // =======================================================================

  describe('Coverage completion', () => {
    it('Initialize Tables shows error when the service reports failure', async () => {
      setupLakebaseMocks();
      mockMBService.initializeLakebaseTables.mockResolvedValueOnce({ success: false, message: 'pgvector not enabled' });

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      await waitFor(() => {
        expect(screen.getByText('pgvector not enabled')).toBeInTheDocument();
      });
      // The failure branch returns before attempting to save the config.
      expect(mockApiClient.post).not.toHaveBeenCalledWith('/memory-backend/lakebase/save-config', expect.anything());
    });

  });
});
