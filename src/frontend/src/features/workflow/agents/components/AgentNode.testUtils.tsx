/**
 * Shared mocks, fixtures and helpers for the AgentNode test files.
 *
 * The module mocks are built here and registered by each test file with
 * `vi.mock(path, async () => (await import('./AgentNode.testUtils')).xxxModule())`,
 * so every file drives the same mock functions. This module must not import
 * AgentNode itself: the factories load it while AgentNode's imports resolve.
 */
import React from 'react';
// The DOM matchers the helpers assert with (setupTests registers them for test files).
import '@testing-library/jest-dom/vitest';
import { vi, expect } from 'vitest';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { ThemeProvider, createTheme, type Theme } from '@mui/material';

/* ------------------------------------------------------------------ */
/* Mock functions                                                      */
/* ------------------------------------------------------------------ */

// ReactFlow — setNodes/setEdges invoke their callback so inner mapper logic executes
export const mockSetNodes = vi.fn((updater: unknown) => {
  if (typeof updater === 'function') {
    updater([
      { id: 'agent-node-1', data: { agentId: 'agent-123', label: 'Test Agent', llm: 'databricks-llama-4-maverick' } },
      { id: 'other-node', data: { agentId: 'other', label: 'Other' } },
    ]);
  }
});
export const mockSetEdges = vi.fn((updater: unknown) => {
  if (typeof updater === 'function') {
    updater([]);
  }
});
export const mockGetNodes = vi.fn((): unknown[] => []);
export const mockGetEdges = vi.fn((): unknown[] => []);

// Agent store
export const mockUpdateAgent = vi.fn();
export const mockGetAgent = vi.fn((): Promise<unknown> => Promise.resolve(null));

// UI Layout store — also exposes getState for handleDoubleClick
export const mockLayoutOrientation = { current: 'vertical' };
export const mockUILayoutGetState = vi.fn(() => ({ layoutOrientation: mockLayoutOrientation.current }));
export const mockProcessType = { current: 'sequential' };

export const mockMarkCurrentTabDirty = vi.fn();
export const mockListEnabledTools = vi.fn((): Promise<unknown[]> => Promise.resolve([
  { id: 1, name: 'WebSearch', title: 'Web Search' },
]));
export const mockUpdateAgentFull = vi.fn((): Promise<unknown> => Promise.resolve({ id: 'agent-123', name: 'Test Agent', llm: 'gpt-4' }));

// Callbacks the AgentForm mock received on its last render
export const captured: {
  onCancel: (() => void) | null;
  onAgentSaved: ((agent: unknown) => void) | null;
} = { onCancel: null, onAgentSaved: null };

/* ------------------------------------------------------------------ */
/* Module factories                                                    */
/* ------------------------------------------------------------------ */

interface HandleProps {
  position: string; type: string; id: string; style?: object; onDoubleClick?: () => void;
}

export const reactflowModule = () => ({
  Handle: ({ position, type, id: handleId, style, onDoubleClick }: HandleProps) => (
    <div
      data-testid={`handle-${type}-${handleId || position}`}
      data-position={position}
      style={style}
      onDoubleClick={onDoubleClick}
    />
  ),
  Position: { Top: 'top', Bottom: 'bottom', Left: 'left', Right: 'right' },
  useReactFlow: () => ({
    setNodes: mockSetNodes,
    setEdges: mockSetEdges,
    getNodes: mockGetNodes,
    getEdges: mockGetEdges,
  }),
});

export const agentStoreModule = () => ({
  useAgentStore: () => ({
    getAgent: mockGetAgent,
    updateAgent: mockUpdateAgent,
  }),
});

export const uiLayoutModule = () => ({
  useUILayoutStore: Object.assign(
    vi.fn((selector: (s: { layoutOrientation: string }) => unknown) => {
      const state = { layoutOrientation: mockLayoutOrientation.current };
      return selector(state);
    }),
    { getState: () => mockUILayoutGetState() },
  ),
});

export const crewExecutionModule = () => ({
  useCrewExecutionStore: vi.fn((selector: (s: { processType: string }) => unknown) => {
    const state = { processType: mockProcessType.current };
    return selector(state);
  }),
});

export const builderDirtyStateModule = () => ({
  useBuilderDirtyState: () => ({ markCurrentTabDirty: mockMarkCurrentTabDirty }),
});

export const toolServiceModule = () => ({
  ToolService: { listEnabledTools: (...args: unknown[]) => mockListEnabledTools(...(args as [])) },
  Tool: {},
});

export const agentServiceModule = () => ({
  Agent: {},
  AgentService: { updateAgentFull: (...args: unknown[]) => mockUpdateAgentFull(...(args as [])) },
});

const savedAgent = {
  id: 'agent-123', name: 'Updated Agent', role: 'Updated', goal: 'g', backstory: 'b',
  llm: 'gpt-4', tools: ['t1'], tool_configs: {}, max_iter: 10, verbose: true,
  allow_delegation: true, cache: false, allow_code_execution: true, code_execution_mode: 'unsafe',
  memory: true, function_calling_llm: 'gpt-4', max_rpm: 5, max_execution_time: 60,
  system_template: 's', prompt_template: 'p', response_template: 'r',
  max_retry_limit: 2, use_system_prompt: true, respect_context_window: true,
  embedder_config: { provider: 'custom' }, knowledge_sources: [],
};

// AgentForm exposes onCancel / onAgentSaved via buttons
export const agentFormModule = () => ({
  default: ({ onCancel, onAgentSaved }: { onCancel: () => void; onAgentSaved: (a: unknown) => void }) => {
    captured.onCancel = onCancel;
    captured.onAgentSaved = onAgentSaved;
    return (
      <div data-testid="agent-form">
        <button data-testid="agent-form-cancel" onClick={onCancel}>Cancel</button>
        <button data-testid="agent-form-save" onClick={() => onAgentSaved(savedAgent)}>Save</button>
      </div>
    );
  },
});

export const llmSelectionDialogModule = () => ({
  default: ({ open, onClose, onSelectLLM }: { open: boolean; onClose: () => void; onSelectLLM: (m: string) => void }) =>
    open ? (
      <div data-testid="llm-dialog">
        <button data-testid="select-llm-btn" onClick={() => onSelectLLM('gpt-4o')}>Select LLM</button>
        <button data-testid="close-llm-btn" onClick={onClose}>Close</button>
      </div>
    ) : null,
});

/* ------------------------------------------------------------------ */
/* Fixtures                                                            */
/* ------------------------------------------------------------------ */

export const theme = createTheme();
export const darkTheme = createTheme({ palette: { mode: 'dark' } });

export const mockAgent = {
  id: 'agent-123',
  name: 'Test Agent',
  role: 'Researcher',
  goal: 'Research things',
  backstory: 'An expert researcher',
  llm: 'databricks-llama-4-maverick',
  tools: [],
  max_iter: 25,
  verbose: false,
  allow_delegation: false,
  cache: true,
  allow_code_execution: false,
  code_execution_mode: 'safe' as const,
};

export const defaultData = {
  agentId: 'agent-123',
  label: 'Test Agent',
  role: 'Researcher',
  goal: 'Research things',
  backstory: 'An expert researcher',
  llm: 'databricks-llama-4-maverick',
  tools: [] as string[],
};

/** Reset implementations that individual tests may have changed. */
export const resetAgentNodeMocks = () => {
  vi.clearAllMocks();
  mockGetAgent.mockResolvedValue(mockAgent);
  mockUpdateAgent.mockImplementation(vi.fn());
  mockUpdateAgentFull.mockResolvedValue({ id: 'agent-123', name: 'Test Agent', llm: 'gpt-4' });
  mockListEnabledTools.mockResolvedValue([{ id: 1, name: 'WebSearch', title: 'Web Search' }]);
  mockLayoutOrientation.current = 'vertical';
  mockProcessType.current = 'sequential';
  mockUILayoutGetState.mockReturnValue({ layoutOrientation: 'vertical' });
  captured.onCancel = null;
  captured.onAgentSaved = null;
};

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */

type AgentNodeComponent = React.ComponentType<{ data: never; id: string }>;

/** A render helper bound to the AgentNode under test. */
export const makeRenderNode = (AgentNode: AgentNodeComponent, nodeTheme: Theme = theme) =>
  (dataOverrides = {}, id = 'agent-node-1') => {
    const data = { ...defaultData, ...dataOverrides };
    return render(
      <ThemeProvider theme={nodeTheme}>
        <AgentNode data={data as never} id={id} />
      </ThemeProvider>,
    );
  };

/** The node's root element, found from its visible name. */
export const agentNodeElement = (name: string = 'Test Agent') =>
  screen.getByText(name).closest('[data-nodetype="agent"]')!;

export const clickAgentNode = async (nodeEl: Element) => {
  await act(async () => {
    fireEvent.click(nodeEl, { button: 0 });
  });
};

export const waitForAgentLoad = () => waitFor(() => expect(mockGetAgent).toHaveBeenCalled());

export const waitForAgentForm = () => waitFor(() => expect(screen.getByTestId('agent-form')).toBeInTheDocument());

export const waitForAgentFormClosed = () =>
  waitFor(() => expect(screen.queryByTestId('agent-form')).not.toBeInTheDocument());

/** Waits for the mount load, then opens the edit form by clicking the node. */
export const openAgentForm = async () => {
  await waitForAgentLoad();
  await clickAgentNode(agentNodeElement());
  await waitForAgentForm();
};

/** Opens the quick model picker from the LLM badge. */
export const openLLMDialog = async () => {
  fireEvent.click(screen.getByText('databricks-llama-4-maverick'));
  await waitFor(() => expect(screen.getByTestId('llm-dialog')).toBeInTheDocument());
};

/** Lets pending promises and timers settle. */
export const settle = () => act(async () => { await new Promise(r => setTimeout(r, 50)); });
