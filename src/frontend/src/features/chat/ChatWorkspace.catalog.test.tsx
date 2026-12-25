/**
 * ChatWorkspace component tests: the rail catalog library (refresh, loading a
 * saved crew/flow) and the pending-run affordance for a loaded crew/flow.
 * Shared mocks: ChatWorkspace.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { h, resetChatWorkspaceHarness, send } from './ChatWorkspace.testUtils';

// The module mocks every ChatWorkspace test file needs. Their state lives in
// ChatWorkspace.testUtils (`h`); `mocks` holds one factory per mocked module.
const { mocks } = await vi.hoisted(() => import('./ChatWorkspace.testUtils'));
vi.mock('../../app/sessions/sessionStore', () => mocks.sessionStore());
vi.mock('./store/executionStore', () => mocks.executionStore());
vi.mock('./store/appStore', () => mocks.appStore());
vi.mock('../../store/models', () => mocks.modelsStore());
vi.mock('../../store/theme', () => mocks.themeStore());
vi.mock('./hooks/useDispatcher', () => mocks.dispatcher());
vi.mock('./hooks/useExecutionStream', () => mocks.executionStream());
vi.mock('./utils/generationStreamManager', () => mocks.generationStreamManager());
vi.mock('./api/executions', () => mocks.executionsApi());
vi.mock('./api/crews', () => mocks.crewsApi());
vi.mock('./persistence/sessionApi', () => mocks.sessionApi());
vi.mock('./components/Preview/PreviewPanel', () => mocks.previewPanel());
vi.mock('./utils/preview', () => mocks.preview());
vi.mock('./components/Chat/ChatContainer', () => mocks.chatContainer());
vi.mock('../../utils/variableDetector', () => mocks.variableDetector());
vi.mock('./utils/crewConfigBuilder', () => mocks.crewConfigBuilder());

import ChatWorkspace from './ChatWorkspace';

// Unmount every rendered ChatWorkspace between tests. Without this, a prior test's
// component stays mounted and its async reconnect effect can fire startExecution on
// the next test's shared mock — polluting the reconnect assertions (got 2× not 1×).
afterEach(() => cleanup());
beforeEach(resetChatWorkspaceHarness);

describe('ChatWorkspace — rail catalog library', () => {
  it('refreshes the rail catalog library on mount', () => {
    render(<ChatWorkspace />);
    expect(h.app.loadCatalog).toHaveBeenCalled();
  });

  it('refreshes the catalog library when the workspace (group) changes', async () => {
    render(<ChatWorkspace />);
    h.app.loadCatalog.mockClear();
    await act(async () => {
      window.dispatchEvent(new Event('group-changed'));
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(h.app.loadCatalog).toHaveBeenCalled();
  });

  it('refreshes the catalog after a card-bookmark save (onSaveCrew)', async () => {
    render(<ChatWorkspace />);
    h.app.loadCatalog.mockClear();
    await act(async () => { fireEvent.click(screen.getByTestId('cc-save')); });
    expect(h.app.loadCatalog).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — loading a saved crew or flow', () => {
  it('loads a saved crew from the rail library into a fresh session', async () => {
    h.app.savedCrews = [{ id: 'c1', name: 'My Saved Crew' }];
    h.app.savedFlows = [];
    h.app.catalogOpen = true; // mocked store: pre-expand (no re-render on set)
    render(<ChatWorkspace />);
    await act(async () => { window.dispatchEvent(new CustomEvent('sessionCatalogLoad', { detail: { kind: 'crew', name: 'My Saved Crew' } })); });
    // saves current state, spins up a new session, restores it, and sends /load
    expect(h.exec.saveSessionState).toHaveBeenCalledWith('s1');
    expect(h.session.createNewSession).toHaveBeenCalled();
    expect(h.exec.restoreSessionState).toHaveBeenCalledWith('s-new');
    expect(h.dispatcherSend).toHaveBeenCalledWith(
      '/load crew My Saved Crew', 'm1', undefined, undefined, undefined, 'Open crew: My Saved Crew', undefined, undefined,
    );
    h.app.savedCrews = [];
    h.app.catalogOpen = false;
  });

  it('loads a saved flow from the rail library (and skips save when no current session)', async () => {
    h.session.currentSessionId = null;
    h.app.savedCrews = [];
    h.app.savedFlows = [{ id: 'f1', name: 'My Saved Flow' }];
    h.app.catalogOpen = true; // mocked store: pre-expand (no re-render on set)
    render(<ChatWorkspace />);
    await act(async () => { window.dispatchEvent(new CustomEvent('sessionCatalogLoad', { detail: { kind: 'flow', name: 'My Saved Flow' } })); });
    expect(h.exec.saveSessionState).not.toHaveBeenCalled();
    expect(h.dispatcherSend).toHaveBeenCalledWith(
      '/load flow My Saved Flow', 'm1', undefined, undefined, undefined, 'Open flow: My Saved Flow', undefined, undefined,
    );
    h.app.savedFlows = [];
    h.app.catalogOpen = false;
  });
});

describe('ChatWorkspace — pending loaded runs', () => {
  it('arms a pending run when a crew is loaded for the current session, then runs it', async () => {
    render(<ChatWorkspace />);
    // dispatcher reports a loaded crew scoped to the current session
    await act(async () => {
      h.dispatcherOpts.onCrewLoaded({ name: 'Loaded Crew', nodes: [], edges: [] }, 's1');
    });
    // the label surfaces in the chat container for the matching session
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('Loaded Crew');
    // running it executes the crew and clears the pending state
    await act(async () => { fireEvent.click(screen.getByTestId('cc-run-pending')); });
    expect(h.createExecution).toHaveBeenCalled();
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('');
  });

  it('falls back to the "crew"/"flow" label when the loaded plan has no name', async () => {
    render(<ChatWorkspace />);
    await act(async () => { h.dispatcherOpts.onCrewLoaded({ nodes: [], edges: [] }, 's1'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('crew');
    await act(async () => { h.dispatcherOpts.onFlowLoaded({ nodes: [], edges: [] }, 's1'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('flow');
  });

  it('arms a pending run for a loaded flow and runs it', async () => {
    render(<ChatWorkspace />);
    await act(async () => { h.dispatcherOpts.onFlowLoaded({ name: 'Loaded Flow', nodes: [], edges: [] }, 's1'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('Loaded Flow');
    await act(async () => { fireEvent.click(screen.getByTestId('cc-run-pending')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('hides the pending-run label when it was armed for a different session', async () => {
    render(<ChatWorkspace />);
    // armed for s2 while viewing s1 -> not surfaced, and running is a no-op
    await act(async () => { h.dispatcherOpts.onCrewLoaded({ name: 'Other Crew', nodes: [], edges: [] }, 's2'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('');
    await act(async () => { fireEvent.click(screen.getByTestId('cc-run-pending')); });
    expect(h.createExecution).not.toHaveBeenCalled();
  });

  it('a genuine user message clears a pending loaded run', async () => {
    render(<ChatWorkspace />);
    await act(async () => { h.dispatcherOpts.onCrewLoaded({ name: 'Armed', nodes: [], edges: [] }, 's1'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('Armed');
    await send('just chatting');
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('');
  });

  it('switching sessions hides a pending run owned by the previous session', async () => {
    const { rerender } = render(<ChatWorkspace />);
    await act(async () => { h.dispatcherOpts.onCrewLoaded({ name: 'Armed', nodes: [], edges: [] }, 's1'); });
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('Armed');
    h.session.currentSessionId = 's2';
    rerender(<ChatWorkspace />);
    expect(screen.getByTestId('cc-pending-label')).toHaveTextContent('');
  });
});
