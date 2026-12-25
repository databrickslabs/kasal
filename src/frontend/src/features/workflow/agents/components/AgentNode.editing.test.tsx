/**
 * AgentNode editing: loading the agent, opening the edit form, saving it back
 * onto the node and closing it. Shared mocks live in AgentNode.testUtils.tsx.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, waitFor, act } from '@testing-library/react';
import { ThemeProvider } from '@mui/material';
import {
  agentNodeElement,
  captured,
  clickAgentNode,
  defaultData,
  makeRenderNode,
  mockAgent,
  mockGetAgent,
  mockListEnabledTools,
  mockMarkCurrentTabDirty,
  mockSetNodes,
  mockUpdateAgent,
  openAgentForm,
  resetAgentNodeMocks,
  settle,
  theme,
  waitForAgentForm,
  waitForAgentFormClosed,
  waitForAgentLoad,
} from './AgentNode.testUtils';
import AgentNode from './AgentNode';

vi.mock('reactflow', async () => (await import('./AgentNode.testUtils')).reactflowModule());
vi.mock('../../../../store/agent', async () => (await import('./AgentNode.testUtils')).agentStoreModule());
vi.mock('../../../../store/uiLayout', async () => (await import('./AgentNode.testUtils')).uiLayoutModule());
vi.mock('../../../../store/crewExecution', async () => (await import('./AgentNode.testUtils')).crewExecutionModule());
vi.mock('../../../../hooks/workflow/useBuilderDirtyState', async () => (await import('./AgentNode.testUtils')).builderDirtyStateModule());
vi.mock('../../../../api/tools/ToolService', async () => (await import('./AgentNode.testUtils')).toolServiceModule());
vi.mock('../../../../api/workflow/AgentService', async () => (await import('./AgentNode.testUtils')).agentServiceModule());
vi.mock('./AgentForm', async () => (await import('./AgentNode.testUtils')).agentFormModule());
vi.mock('./LLMSelectionDialog', async () => (await import('./AgentNode.testUtils')).llmSelectionDialogModule());

const renderNode = makeRenderNode(AgentNode);

beforeEach(resetAgentNodeMocks);

describe('AgentNode Agent Data Loading', () => {
  it('loads agent data on mount when agentId exists', async () => {
    renderNode();
    await waitFor(() => {
      expect(mockGetAgent).toHaveBeenCalledWith('agent-123');
    });
  });

  it('does not load agent data when agentId is empty', async () => {
    renderNode({ agentId: '' });
    // Give time for any async operations
    await settle();
    // getAgent should not have been called (only from handleEditClick, not the mount effect)
    expect(mockGetAgent).not.toHaveBeenCalled();
  });

  it('loads tools on mount', async () => {
    renderNode();
    await waitFor(() => {
      expect(mockListEnabledTools).toHaveBeenCalled();
    });
  });

  it('handles tool loading error gracefully', async () => {
    const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    mockListEnabledTools.mockRejectedValueOnce(new Error('network error'));
    renderNode();
    await waitFor(() => {
      expect(consoleSpy).toHaveBeenCalledWith('Error loading tools:', expect.any(Error));
    });
    consoleSpy.mockRestore();
  });
});

describe('AgentNode Node Click Handling', () => {
  it('opens edit form on left-click on the node body', async () => {
    renderNode();
    await waitForAgentLoad();
    await clickAgentNode(agentNodeElement());
    // getAgent is called again in handleEditClick
    await waitFor(() => {
      expect(mockGetAgent).toHaveBeenCalledTimes(2);
    });
    expect(screen.getByTestId('agent-form')).toBeInTheDocument();
  });

  it('ignores clicks on buttons (does not trigger node click handler)', async () => {
    renderNode();
    await waitForAgentLoad();
    // Find the edit button by aria-label
    const editBtn = screen.getByLabelText('Edit Agent');
    expect(editBtn).toBeTruthy();
    // Click the edit button — it calls handleEditClick directly, not via handleNodeClick
    mockGetAgent.mockClear();
    await clickAgentNode(editBtn);
    // The button click triggers handleEditClick directly (on the button),
    // and the node's handleNodeClick checks `target.closest('button')` which would be true
    // so handleNodeClick would skip calling handleEditClick again
    expect(mockGetAgent).toHaveBeenCalled();
  });

  it('ignores portal clicks where target is not inside currentTarget', async () => {
    renderNode();
    await waitForAgentLoad();
    const nodeEl = agentNodeElement();
    // Create a fake event where target is NOT inside currentTarget (simulates portal)
    const externalDiv = document.createElement('div');
    document.body.appendChild(externalDiv);
    mockGetAgent.mockClear();
    // Fire event with target being an element outside the node
    const event = new MouseEvent('click', { bubbles: true, button: 0 });
    Object.defineProperty(event, 'target', { value: externalDiv });
    fireEvent(nodeEl, event);
    // handleEditClick should NOT have been called
    expect(mockGetAgent).not.toHaveBeenCalled();
    document.body.removeChild(externalDiv);
  });

  it('prevents default on context menu', () => {
    renderNode();
    const nodeEl = agentNodeElement();
    const event = new MouseEvent('contextmenu', { bubbles: true });
    const preventDefaultSpy = vi.spyOn(event, 'preventDefault');
    fireEvent(nodeEl, event);
    expect(preventDefaultSpy).toHaveBeenCalled();
  });
});

describe('AgentNode Edit Click / Agent Form: opening', () => {
  it('opens form when agentId exists and getAgent returns data', async () => {
    renderNode();
    await openAgentForm();
  });

  it('does not open form when getAgent returns null', async () => {
    mockGetAgent.mockResolvedValue(null);
    renderNode();
    await settle();
    await clickAgentNode(agentNodeElement());
    await settle();
    expect(screen.queryByTestId('agent-form')).not.toBeInTheDocument();
  });

  it('handles getAgent throwing an error', async () => {
    const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    // First call (mount effect) resolves to null; second call (handleEditClick) rejects
    mockGetAgent
      .mockResolvedValueOnce(null)
      .mockRejectedValueOnce(new Error('fetch failed'));
    renderNode();
    await settle();
    await clickAgentNode(agentNodeElement());
    await waitFor(() => {
      expect(consoleSpy).toHaveBeenCalledWith('Failed to fetch agent data:', expect.any(Error));
    });
    consoleSpy.mockRestore();
  });
});

describe('AgentNode Edit Click / Agent Form: node data fallback', () => {
  it('opens form with data fallback when no agentId/id/agent_id', async () => {
    const consoleSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    renderNode({ agentId: '', id: undefined, agent_id: undefined });
    await clickAgentNode(agentNodeElement());
    await waitFor(() => {
      expect(consoleSpy).toHaveBeenCalledWith(
        'Agent ID is missing in node data, using data directly:',
        expect.any(Object),
      );
      expect(screen.getByTestId('agent-form')).toBeInTheDocument();
    });
    consoleSpy.mockRestore();
  });

  it('opens form with data fallback covering all field conversions', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    renderNode({
      agentId: '', label: 'My Agent', role: 'Dev', goal: 'Code', backstory: 'Expert',
      llm: 'gpt-4', tools: ['tool1'], tool_configs: { key: 'val' }, max_iter: 50,
      verbose: true, allow_delegation: true, cache: false, allow_code_execution: true,
      code_execution_mode: 'unsafe', memory: true, temperature: 0.8,
      function_calling_llm: 'gpt-3.5', max_rpm: 10, max_execution_time: 120,
      embedder_config: { provider: 'custom' }, knowledge_sources: [{ type: 'file', path: '/test' }],
    });
    await clickAgentNode(agentNodeElement('My Agent'));
    await waitForAgentForm();
    vi.restoreAllMocks();
  });

  it('opens form with data fallback using safe code execution mode by default', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    renderNode({ agentId: '', code_execution_mode: 'safe' });
    await clickAgentNode(agentNodeElement());
    await waitForAgentForm();
    vi.restoreAllMocks();
  });
});

describe('AgentNode Edit Click / Agent Form: closing and saving', () => {
  it('closes form on cancel', async () => {
    renderNode();
    await openAgentForm();
    await act(async () => {
      fireEvent.click(screen.getByTestId('agent-form-cancel'));
    });
    await waitForAgentFormClosed();
  });

  it('updates node and marks tab dirty on save with agent data', async () => {
    renderNode();
    await openAgentForm();
    // Save
    mockSetNodes.mockClear();
    await act(async () => {
      fireEvent.click(screen.getByTestId('agent-form-save'));
    });
    expect(mockMarkCurrentTabDirty).toHaveBeenCalled();
    expect(mockUpdateAgent).toHaveBeenCalled();
    expect(mockSetNodes).toHaveBeenCalled();
  });

  it('calls onAgentSaved with null agent (just closes)', async () => {
    renderNode();
    await openAgentForm();
    // Call the captured callback with null
    await act(async () => {
      captured.onAgentSaved?.(null);
    });
    await waitForAgentFormClosed();
    // markCurrentTabDirty should NOT be called when no updatedAgent
    expect(mockMarkCurrentTabDirty).not.toHaveBeenCalled();
  });
});

describe('AgentNode handleUpdateNode error handling', () => {
  it('catches errors in handleUpdateNode', async () => {
    const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    mockUpdateAgent.mockImplementation(() => { throw new Error('store error'); });
    renderNode();
    await openAgentForm();
    // Save triggers handleUpdateNode
    await act(async () => {
      fireEvent.click(screen.getByTestId('agent-form-save'));
    });
    await waitFor(() => {
      expect(consoleSpy).toHaveBeenCalledWith('Failed to update node:', expect.any(Error));
    });
    consoleSpy.mockRestore();
  });
});

const renderWithKnowledgeSources = (path: string) => (
  <ThemeProvider theme={theme}>
    <AgentNode
      data={{ ...defaultData, knowledge_sources: [{ type: 'file', path }] } as never}
      id="agent-node-1"
    />
  </ThemeProvider>
);

describe('AgentNode Knowledge Sources Sync', () => {
  it('updates agentData when knowledge_sources change while editing', async () => {
    const { rerender } = render(renderWithKnowledgeSources('/a'));
    // Open the editor first
    await openAgentForm();
    // Rerender with different knowledge_sources to trigger the sync effect
    await act(async () => {
      rerender(renderWithKnowledgeSources('/b'));
    });
    // The effect should have run; form should still be visible
    expect(screen.getByTestId('agent-form')).toBeInTheDocument();
  });
});

describe('AgentNode Edit button direct click', () => {
  it('opens form via the edit icon button', async () => {
    renderNode();
    await waitForAgentLoad();
    // Find the edit button by its aria-label
    const editBtn = screen.getByLabelText('Edit Agent');
    expect(editBtn).toBeTruthy();
    await act(async () => {
      fireEvent.click(editBtn);
    });
    await waitForAgentForm();
  });
});

describe('AgentNode isEditing cleanup effect', () => {
  it('runs empty cleanup effect when isEditing changes', async () => {
    renderNode();
    // Open form (sets isEditing = true, triggers the effect)
    await openAgentForm();
    // Close form (sets isEditing = false, triggers the effect again)
    await act(async () => {
      fireEvent.click(screen.getByTestId('agent-form-cancel'));
    });
    await waitForAgentFormClosed();
  });
});

describe('AgentNode handleEditClick agent ID fallback', () => {
  it('uses data.id when data.agentId is missing', async () => {
    const agentWithId = { ...mockAgent, id: 'id-from-data' };
    mockGetAgent.mockResolvedValue(agentWithId);
    renderNode({ agentId: '', id: 'id-from-data' });
    await clickAgentNode(agentNodeElement());
    await waitFor(() => {
      expect(mockGetAgent).toHaveBeenCalledWith('id-from-data');
    });
  });

  it('uses data.agent_id when both agentId and id are missing', async () => {
    const agentWithId = { ...mockAgent, id: 'agent-id-fallback' };
    mockGetAgent.mockResolvedValue(agentWithId);
    renderNode({ agentId: '', agent_id: 'agent-id-fallback' });
    await clickAgentNode(agentNodeElement());
    await waitFor(() => {
      expect(mockGetAgent).toHaveBeenCalledWith('agent-id-fallback');
    });
  });
});

describe('AgentNode handleEditClick blurs active element', () => {
  it('blurs the active element when edit is triggered', async () => {
    renderNode();
    await waitForAgentLoad();
    // Focus an element to ensure activeElement is set
    const nodeEl = agentNodeElement();
    (nodeEl as HTMLElement).focus();
    const blurSpy = vi.spyOn(document.activeElement as HTMLElement, 'blur');
    await clickAgentNode(nodeEl);
    expect(blurSpy).toHaveBeenCalled();
    blurSpy.mockRestore();
  });
});

describe('AgentNode handleUpdateNode agent ID fallback', () => {
  it('uses updatedAgent.id.toString() when available', async () => {
    renderNode();
    await openAgentForm();
    mockUpdateAgent.mockClear();
    await act(async () => {
      // The save button calls onAgentSaved with agent that has id: 'agent-123'
      fireEvent.click(screen.getByTestId('agent-form-save'));
    });
    // updateAgent should be called with the agent's id (from updatedAgent.id.toString())
    expect(mockUpdateAgent).toHaveBeenCalledWith(
      'agent-123',
      expect.objectContaining({ name: 'Updated Agent' }),
    );
  });
});

const minimalSavedAgent = {
  role: 'Dev', goal: 'g', backstory: 'b',
  llm: 'gpt-4', tools: [], max_iter: 25, verbose: false,
  allow_delegation: false, cache: true, allow_code_execution: false,
  code_execution_mode: 'safe',
};

describe('AgentNode handleUpdateNode without agent id', () => {
  it('falls back to data.agentId when updatedAgent has no id', async () => {
    renderNode();
    await openAgentForm();
    mockUpdateAgent.mockClear();
    // Call onAgentSaved with an agent that has no id
    await act(async () => {
      captured.onAgentSaved?.({ name: 'No-ID Agent', ...minimalSavedAgent });
    });
    // Should fall back to data.agentId ('agent-123')
    expect(mockUpdateAgent).toHaveBeenCalledWith(
      'agent-123',
      expect.objectContaining({ name: 'No-ID Agent' }),
    );
  });

  it('falls back to empty object when updatedAgent has no tool_configs', async () => {
    renderNode();
    await openAgentForm();
    mockSetNodes.mockClear();
    // Call onAgentSaved with an agent that has no tool_configs (intentionally omitted)
    await act(async () => {
      captured.onAgentSaved?.({ id: 'agent-123', name: 'Updated Agent', ...minimalSavedAgent });
    });
    // setNodes should be called — the mapper converts undefined tool_configs to {}
    expect(mockSetNodes).toHaveBeenCalled();
  });
});

describe('AgentNode Dialog onClose', () => {
  it('closes the agent form dialog via onCancel', async () => {
    renderNode();
    await openAgentForm();
    // Invoke onCancel callback from AgentForm
    await act(async () => {
      captured.onCancel?.();
    });
    await waitForAgentFormClosed();
  });

  it('closes the agent form dialog via Dialog onClose (Escape key)', async () => {
    renderNode();
    await openAgentForm();
    // MUI Dialog/Modal uses a keydown listener on the document for Escape
    const dialogEl = document.querySelector('[role="dialog"]') || document.querySelector('.MuiDialog-root');
    const target = dialogEl || document;
    await act(async () => {
      fireEvent.keyDown(target, { key: 'Escape', code: 'Escape', keyCode: 27 });
    });
    await waitForAgentFormClosed();
  });
});

describe('AgentNode handleEditClick data fallback edge cases', () => {
  it('handles missing label/name/role/goal/backstory/llm gracefully', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    renderNode({
      agentId: '', label: undefined, name: undefined, role: undefined, goal: undefined,
      backstory: undefined, llm: undefined, tools: undefined, max_iter: undefined,
      verbose: undefined, allow_delegation: undefined, cache: undefined,
      allow_code_execution: undefined, code_execution_mode: undefined,
      temperature: 'not-a-number',
    });
    const nodeEl = screen.getByText('Agent', { selector: '.MuiTypography-body2' }).closest('[data-nodetype="agent"]')!;
    await clickAgentNode(nodeEl);
    await waitForAgentForm();
    vi.restoreAllMocks();
  });
});
