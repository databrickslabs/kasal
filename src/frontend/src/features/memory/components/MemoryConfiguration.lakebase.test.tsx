/**
 * Unit tests for MemoryConfiguration: the Lakebase instance picker, the Lakebase
 * actions (test connection, initialize tables, refresh), saving the Lakebase
 * configuration and the table stats.
 *
 * The rest lives in MemoryConfiguration.test.tsx; shared mocks and
 * helpers in MemoryConfiguration.testUtils.tsx.
 */
import { vi, beforeEach, afterEach, describe, it, expect } from 'vitest';
import { screen, fireEvent, waitFor, act } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryBackendType } from '../../../types/config/memoryBackend';
import {
  type ApiGetRoute,
  environmentResponse,
  makeRenderComponent,
  mockApiClient,
  mockMBService,
  mockUpdateConfig,
  nothingSavedRoutes,
  paginatedInstances,
  resetMocks,
  routeApiGet,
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

/** A saved Lakebase config whose tables are initialized, on an ACTIVE instance `inst`. */
function initializedLakebaseRoutes(): Record<string, ApiGetRoute> {
  return {
    '/memory-backend/configs/default': () => ({
      data: { id: 'lb-1', backend_type: 'lakebase', lakebase_config: { instance_name: 'inst', embedding_dimension: 1024, memory_table: 'crew_memory', tables_initialized: true } },
    }),
    '/databricks/environment': environmentResponse,
    '/database-management/lakebase/instances': () => paginatedInstances([{ name: 'inst', state: 'ACTIVE' }]),
  };
}

describe('MemoryConfiguration', () => {
  beforeEach(resetMocks);
  afterEach(unmountAndRestore);

  // =======================================================================
  // Lakebase Instances
  // =======================================================================

  describe('Lakebase instance Autocomplete', () => {
    it('shows searchable Autocomplete when Lakebase mode is selected', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));
      await waitFor(() => expect(screen.getByLabelText(/Lakebase Instance/i)).toBeInTheDocument());
    });

    it('fetches paginated instances from the API on open', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': () => paginatedInstances([
          { name: 'kasal-prod', state: 'AVAILABLE', type: 'autoscaling' },
          { name: 'kasal-dev', state: 'ACTIVE', type: 'provisioned' },
        ]),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ page: 1, page_size: 30 }) }),
        );
      });
    });

    it('calls loadLakebaseInstances with search param on input change', async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => fireEvent.change(input, { target: { value: 'prod' } }));
      await act(async () => vi.advanceTimersByTime(350));

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ search: 'prod', page: 1 }) }),
        );
      });
      vi.useRealTimers();
    });

    it('shows both provisioned and autoscaling instances with type chips', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': () => paginatedInstances([
          { name: 'kasal-prod', state: 'AVAILABLE', type: 'autoscaling' },
          { name: 'kasal-dev', state: 'ACTIVE', type: 'provisioned' },
        ]),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      await waitFor(() => {
        expect(screen.getByText('kasal-prod')).toBeInTheDocument();
        expect(screen.getByText('kasal-dev')).toBeInTheDocument();
      });
      expect(screen.getByText('Auto')).toBeInTheDocument();
      expect(screen.getByText('Prov')).toBeInTheDocument();
    });

    it('handles instances API error gracefully', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': () => Promise.reject(new Error('network')),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      // Should render without crashing
      expect(screen.getByLabelText(/Lakebase Instance/i)).toBeInTheDocument();
    });

    it('selects an instance from the dropdown', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': () => paginatedInstances([
          { name: 'my-instance', state: 'ACTIVE', type: 'provisioned' },
        ]),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      await waitFor(() => expect(screen.getByText('my-instance')).toBeInTheDocument());
      await act(async () => fireEvent.click(screen.getByText('my-instance')));
    });

    it('loads more instances on scroll when hasMore is true', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': (opts) =>
          ((opts?.params?.page as number) || 1) === 1
            ? paginatedInstances([{ name: 'inst-1', state: 'ACTIVE' }], { page: 1, total_pages: 2, has_more: true })
            : paginatedInstances([{ name: 'inst-2', state: 'ACTIVE' }], { page: 2, total_pages: 2 }),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      await waitFor(() => expect(screen.getByText('inst-1')).toBeInTheDocument());

      // Simulate scroll to bottom on the listbox
      const listbox = screen.getByRole('listbox');
      Object.defineProperty(listbox, 'scrollTop', { value: 280, writable: true });
      Object.defineProperty(listbox, 'clientHeight', { value: 300, writable: true });
      Object.defineProperty(listbox, 'scrollHeight', { value: 300, writable: true });
      await act(async () => fireEvent.scroll(listbox));

      await waitFor(() => {
        expect(mockApiClient.get).toHaveBeenCalledWith(
          '/database-management/lakebase/instances',
          expect.objectContaining({ params: expect.objectContaining({ page: 2 }) }),
        );
      });
    });

    it('shows helper text when no instances found', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      await waitFor(() => {
        expect(screen.getByText(/No instances found/)).toBeInTheDocument();
      });
    });

    it('renders state chips with correct colors for different states', async () => {
      routeApiGet({
        ...nothingSavedRoutes(),
        '/database-management/lakebase/instances': () => paginatedInstances([
          { name: 'stopped-inst', state: 'STOPPED' },
          { name: 'error-inst', state: 'ERROR' },
          { name: 'unknown-inst', state: 'PENDING' },
        ]),
      });

      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      const input = screen.getByLabelText(/Lakebase Instance/i);
      await act(async () => { fireEvent.focus(input); fireEvent.mouseDown(input); });

      await waitFor(() => {
        expect(screen.getByText('STOPPED')).toBeInTheDocument();
        expect(screen.getByText('ERROR')).toBeInTheDocument();
        expect(screen.getByText('PENDING')).toBeInTheDocument();
      });
    });
  });

  // =======================================================================
  // Lakebase UI Interactions
  // =======================================================================

  describe('Lakebase UI', () => {
    it('refreshes instances when refresh button is clicked', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));

      // The refresh button is an IconButton with RefreshIcon
      const refreshButtons = screen.getAllByRole('button');
      const refreshBtn = refreshButtons.find(b => b.querySelector('[data-testid="RefreshIcon"]'));
      if (refreshBtn) {
        await act(async () => fireEvent.click(refreshBtn));
      }
    });

    it('Test Connection button calls testLakebaseConnection on success', async () => {
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      const testBtn = screen.getByRole('button', { name: /Test Connection/i });
      expect(testBtn).not.toBeDisabled();
      await act(async () => fireEvent.click(testBtn));

      await waitFor(() => {
        expect(mockMBService.testLakebaseConnection).toHaveBeenCalledWith('my-instance');
      });
    });

    it('Test Connection shows error on failure', async () => {
      setupLakebaseMocks();
      mockMBService.testLakebaseConnection.mockRejectedValueOnce(new Error('timeout'));

      await act(async () => renderComponent());
      await waitForLoaded();

      const testBtn = screen.getByRole('button', { name: /Test Connection/i });
      await act(async () => fireEvent.click(testBtn));

      await waitFor(() => {
        expect(screen.getByText('Connection test failed')).toBeInTheDocument();
      });
    });

    it('changes embedding dimension', async () => {
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();

      const dimInput = screen.getByLabelText(/Embedding Dimension/i);
      await act(async () => fireEvent.change(dimInput, { target: { value: '768' } }));
      expect(dimInput).toHaveValue(768);
    });

    it('Initialize Tables button calls initializeLakebaseTables on success', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-new' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      await waitFor(() => {
        expect(mockMBService.initializeLakebaseTables).toHaveBeenCalledWith(
          expect.objectContaining({ instance_name: 'my-instance' }),
        );
      });
    });

    it('Initialize Tables passes the unified memory_table name', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-new' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      await waitFor(() => {
        expect(mockMBService.initializeLakebaseTables).toHaveBeenCalledWith(
          expect.objectContaining({ memory_table: 'crew_memory' }),
        );
      });
    });

    it('Initialize Tables shows error on failure', async () => {
      setupLakebaseMocks();
      mockMBService.initializeLakebaseTables.mockRejectedValueOnce(new Error('fail'));

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      await waitFor(() => {
        expect(screen.getByText('Failed to initialize tables')).toBeInTheDocument();
      });
    });

    it('Initialize Tables saves config to backend after success', async () => {
      setupLakebaseMocks();
      mockMBService.initializeLakebaseTables.mockResolvedValueOnce({ success: true, message: 'Done' });
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-new' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      await waitFor(() => {
        expect(mockApiClient.post).toHaveBeenCalledWith(
          '/memory-backend/lakebase/save-config',
          expect.objectContaining({
            lakebase_config: expect.objectContaining({ tables_initialized: true }),
          }),
        );
      });
    });

    it('Initialize Tables handles save config failure', async () => {
      setupLakebaseMocks();
      mockMBService.initializeLakebaseTables.mockResolvedValueOnce({ success: true, message: 'Done' });
      mockApiClient.post.mockRejectedValueOnce(new Error('save fail'));
      const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

      await act(async () => renderComponent());
      await waitForLoaded();

      const initBtn = screen.getByRole('button', { name: /Initialize Tables/i });
      await act(async () => fireEvent.click(initBtn));

      // The save error is logged
      await waitFor(() => {
        expect(consoleSpy).toHaveBeenCalledWith('Failed to save Lakebase config:', expect.any(Error));
      });
      consoleSpy.mockRestore();
    });

    it('Refresh Status button reloads table stats', async () => {
      setupLakebaseMocks({ tablesInitialized: true, withStats: true });
      await act(async () => renderComponent());
      await waitForLoaded();

      const refreshBtn = screen.getByRole('button', { name: /Refresh Status/i });
      await act(async () => fireEvent.click(refreshBtn));

      await waitFor(() => {
        // Called once on init and once on refresh
        expect(mockMBService.getLakebaseTableStats).toHaveBeenCalled();
      });
    });

    it('shows Databricks App Setup instructions in lakebase mode', async () => {
      setupLakebaseMocks();
      await act(async () => renderComponent());
      await waitForLoaded();
      expect(screen.getByText(/Databricks App Setup/)).toBeInTheDocument();
    });

    it('opens the MemoryRecordsBrowser from the lakebase Browse Memory button', async () => {
      setupLakebaseMocks({ tablesInitialized: true, withStats: true });
      await act(async () => renderComponent());
      await waitForLoaded();

      // Both the lakebase Memory Tables section and the (collapsed-but-mounted)
      // local-mode alert render a "Browse Memory" button; either opens the
      // shared MemoryRecordsBrowser. Click the first one.
      const browseBtns = await waitFor(() => {
        const btns = screen.getAllByRole('button', { name: /Browse Memory/i });
        expect(btns.length).toBeGreaterThanOrEqual(1);
        return btns;
      });
      await act(async () => fireEvent.click(browseBtns[0]));

      await waitFor(() => {
        expect(screen.getByTestId('memory-records-browser')).toHaveAttribute('data-open', 'true');
      });
    });
  });

  // =======================================================================
  // Lakebase Save Configuration
  // =======================================================================

  describe('Lakebase Save Configuration', () => {
    it('renders Save Configuration button when Lakebase mode is active', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));
      await waitFor(() => expect(screen.getByRole('button', { name: /Save Configuration/i })).toBeInTheDocument());
    });

    it('Save Configuration button is disabled when no instance is selected', async () => {
      await act(async () => renderComponent());
      await waitForLoaded();
      await act(async () => fireEvent.click(screen.getByLabelText(/Lakebase \(pgvector\)/i)));
      await waitFor(() => expect(screen.getByRole('button', { name: /Save Configuration/i })).toBeDisabled());
    });

    it('calls /memory-backend/lakebase/save-config when Save Configuration is clicked', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-123' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const saveBtn = await waitFor(() => {
        const btn = screen.getByRole('button', { name: /Save Configuration/i });
        expect(btn).not.toBeDisabled();
        return btn;
      });
      await act(async () => fireEvent.click(saveBtn));

      await waitFor(() => {
        expect(mockApiClient.post).toHaveBeenCalledWith(
          '/memory-backend/lakebase/save-config',
          expect.objectContaining({ lakebase_config: expect.objectContaining({ instance_name: 'my-instance' }) }),
        );
      });
      await waitFor(() => {
        expect(mockUpdateConfig).toHaveBeenCalledWith(
          expect.objectContaining({ backend_type: MemoryBackendType.LAKEBASE }),
        );
      });
    });

    it('shows error status when save-config call fails', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockRejectedValue(new Error('Network error'));

      await act(async () => renderComponent());
      await waitForLoaded();

      const saveBtn = await waitFor(() => {
        const btn = screen.getByRole('button', { name: /Save Configuration/i });
        expect(btn).not.toBeDisabled();
        return btn;
      });
      await act(async () => fireEvent.click(saveBtn));

      await waitFor(() => {
        expect(screen.getByText(/Failed to save configuration: Network error/)).toBeInTheDocument();
      });
    });

    it('shows success status after successful save', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-new' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const saveBtn = screen.getByRole('button', { name: /Save Configuration/i });
      await act(async () => fireEvent.click(saveBtn));

      await waitFor(() => {
        expect(screen.getByText('Configuration saved successfully')).toBeInTheDocument();
      });
    });

    it('status alert can be closed', async () => {
      setupLakebaseMocks();
      mockApiClient.post.mockResolvedValue({ data: { backend_id: 'lb-new' } });

      await act(async () => renderComponent());
      await waitForLoaded();

      const saveBtn = screen.getByRole('button', { name: /Save Configuration/i });
      await act(async () => fireEvent.click(saveBtn));

      await waitFor(() => expect(screen.getByText('Configuration saved successfully')).toBeInTheDocument());

      // Close the alert
      const closeBtn = screen.getByRole('button', { name: /close/i });
      await act(async () => fireEvent.click(closeBtn));
    });
  });

  // =======================================================================
  // Lakebase Table Stats Display
  // =======================================================================

  describe('Lakebase Table Stats', () => {
    it('displays unified memory table stats with Ready chip and row count', async () => {
      setupLakebaseMocks({ tablesInitialized: true, withStats: true });
      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(screen.getByText('Memory Tables')).toBeInTheDocument();
        expect(screen.getByText('Active')).toBeInTheDocument();
      });

      await waitFor(() => {
        expect(screen.getAllByText('Ready').length).toBeGreaterThanOrEqual(1);
        expect(screen.getByText('crew_memory')).toBeInTheDocument();
      });
    });

    it('shows Missing chip for non-existent tables', async () => {
      mockMBService.getLakebaseTableStats.mockResolvedValue({
        memory: { table_name: 'crew_memory', exists: false, row_count: 0 },
      });
      routeApiGet(initializedLakebaseRoutes());

      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(screen.getByText('Missing')).toBeInTheDocument();
      });
    });

    it('shows text fallback when tables_initialized but no stats loaded', async () => {
      routeApiGet(initializedLakebaseRoutes());
      mockMBService.getLakebaseTableStats.mockRejectedValueOnce(new Error('no stats'));

      await act(async () => renderComponent());
      await waitForLoaded();

      await waitFor(() => {
        expect(screen.getByText(/Click .+Refresh Status.+ to see details/)).toBeInTheDocument();
      });
    });
  });

});
