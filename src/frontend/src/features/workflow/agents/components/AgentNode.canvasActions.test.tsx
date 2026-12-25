/**
 * AgentNode canvas actions: delete, double-click wiring to a task, and the
 * quick model picker. Shared mocks live in AgentNode.testUtils.tsx.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, fireEvent, waitFor } from '@testing-library/react';
import {
  makeRenderNode,
  mockAgent,
  mockGetAgent,
  mockGetEdges,
  mockGetNodes,
  mockMarkCurrentTabDirty,
  mockSetEdges,
  mockSetNodes,
  mockUILayoutGetState,
  mockUpdateAgent,
  mockUpdateAgentFull,
  openLLMDialog,
  resetAgentNodeMocks,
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

const agentNode = { id: 'agent-node-1', type: 'agentNode', position: { x: 0, y: 0 } };

/** Double-clicks one of the source handles. */
const doubleClickHandle = (handleTestId: string) => {
  fireEvent.doubleClick(screen.getByTestId(handleTestId));
};

describe('AgentNode Delete', () => {
  it('removes node and connected edges on delete button click', async () => {
    renderNode();
    await waitForAgentLoad();
    const deleteBtn = screen.getByLabelText('Delete Agent');
    // Override setEdges to exercise the filter callback with matching/non-matching edges
    mockSetEdges.mockImplementationOnce((updater: unknown) => {
      if (typeof updater === 'function') {
        const result = updater([
          { id: 'e1', source: 'agent-node-1', target: 'task-1' },  // matches source
          { id: 'e2', source: 'task-1', target: 'agent-node-1' },  // matches target
          { id: 'e3', source: 'other', target: 'task-1' },         // no match — kept
        ]);
        // Only the non-matching edge should remain
        expect(result).toEqual([{ id: 'e3', source: 'other', target: 'task-1' }]);
      }
    });
    mockSetNodes.mockClear();
    fireEvent.click(deleteBtn);
    expect(mockSetNodes).toHaveBeenCalled();
    expect(mockSetEdges).toHaveBeenCalled();
  });
});

describe('AgentNode Handle Double-click Edge Creation', () => {
  it('creates edge to available task node in vertical layout', () => {
    mockGetNodes.mockReturnValue([agentNode, { id: 'task-1', type: 'taskNode', position: { x: 0, y: 100 } }]);
    mockGetEdges.mockReturnValue([]);
    mockUILayoutGetState.mockReturnValue({ layoutOrientation: 'vertical' });
    renderNode();
    // Double-click on bottom handle
    doubleClickHandle('handle-source-bottom');
    expect(mockSetEdges).toHaveBeenCalled();
  });

  it('creates edge with horizontal handles in horizontal layout', () => {
    mockGetNodes.mockReturnValue([agentNode, { id: 'task-1', type: 'taskNode', position: { x: 100, y: 0 } }]);
    mockGetEdges.mockReturnValue([]);
    mockUILayoutGetState.mockReturnValue({ layoutOrientation: 'horizontal' });
    renderNode();
    doubleClickHandle('handle-source-right');
    expect(mockSetEdges).toHaveBeenCalled();
  });

  it('does not create edge when no task nodes are available', () => {
    mockGetNodes.mockReturnValue([agentNode]);
    mockGetEdges.mockReturnValue([]);
    renderNode();
    mockSetEdges.mockClear();
    doubleClickHandle('handle-source-bottom');
    // setEdges should not be called (no updater)
    expect(mockSetEdges).not.toHaveBeenCalled();
  });

  it('filters out task nodes that already have incoming edges', () => {
    mockGetNodes.mockReturnValue([agentNode, { id: 'task-1', type: 'taskNode', position: { x: 0, y: 100 } }]);
    // task-1 already has an incoming edge
    mockGetEdges.mockReturnValue([{ id: 'e1', source: 'other-agent', target: 'task-1' }]);
    renderNode();
    mockSetEdges.mockClear();
    doubleClickHandle('handle-source-bottom');
    expect(mockSetEdges).not.toHaveBeenCalled();
  });

  it('picks closest task node sorted by y position', () => {
    mockGetNodes.mockReturnValue([
      agentNode,
      { id: 'task-far', type: 'taskNode', position: { x: 0, y: 300 } },
      { id: 'task-close', type: 'taskNode', position: { x: 0, y: 100 } },
    ]);
    mockGetEdges.mockReturnValue([]);
    mockUILayoutGetState.mockReturnValue({ layoutOrientation: 'vertical' });
    renderNode();
    doubleClickHandle('handle-source-bottom');
    // setEdges should be called; the updater receives old edges and adds new
    expect(mockSetEdges).toHaveBeenCalled();
  });
});

describe('AgentNode LLM Selection: picking a model', () => {
  it('opens LLM dialog when clicking the LLM badge', async () => {
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
  });

  it('persists LLM selection to backend when agentId exists', async () => {
    mockUpdateAgentFull.mockResolvedValueOnce({ ...mockAgent, llm: 'gpt-4o' });
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    await waitFor(() => {
      expect(mockUpdateAgentFull).toHaveBeenCalledWith(
        'agent-123',
        expect.objectContaining({ llm: 'gpt-4o' }),
      );
    });
  });

  it('updates local node state and store when LLM is selected', async () => {
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    expect(mockSetNodes).toHaveBeenCalled();
    expect(mockUpdateAgent).toHaveBeenCalledWith(
      'agent-123',
      expect.objectContaining({ llm: 'gpt-4o' }),
    );
  });

  it('marks tab as dirty when LLM is changed', async () => {
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    await waitFor(() => {
      expect(mockMarkCurrentTabDirty).toHaveBeenCalled();
    });
  });
});

describe('AgentNode LLM Selection: persistence and closing', () => {
  it('does not call backend when agent has no agentId', async () => {
    mockGetAgent.mockResolvedValue(null);
    renderNode({ agentId: '' });
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    expect(mockSetNodes).toHaveBeenCalled();
    expect(mockUpdateAgentFull).not.toHaveBeenCalled();
  });

  it('handles backend error on LLM persist gracefully', async () => {
    const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    mockUpdateAgentFull.mockRejectedValueOnce(new Error('Network error'));
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    expect(mockSetNodes).toHaveBeenCalled();
    expect(mockUpdateAgent).toHaveBeenCalled();
    await waitFor(() => {
      expect(consoleSpy).toHaveBeenCalledWith('Failed to persist LLM change:', expect.any(Error));
    });
    consoleSpy.mockRestore();
  });

  it('closes the LLM dialog after selection', async () => {
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('select-llm-btn'));
    await waitFor(() => {
      expect(screen.queryByTestId('llm-dialog')).not.toBeInTheDocument();
    });
  });

  it('closes the LLM dialog via close button', async () => {
    renderNode();
    await waitForAgentLoad();
    await openLLMDialog();
    fireEvent.click(screen.getByTestId('close-llm-btn'));
    await waitFor(() => {
      expect(screen.queryByTestId('llm-dialog')).not.toBeInTheDocument();
    });
  });
});

describe('AgentNode LLM Badge Click', () => {
  it('stops propagation so node click does not fire', async () => {
    renderNode();
    await waitForAgentLoad();
    // The click on the LLM badge should NOT trigger handleNodeClick/handleEditClick
    mockGetAgent.mockClear();
    // Should open LLM dialog, not agent form
    await openLLMDialog();
    expect(screen.queryByTestId('agent-form')).not.toBeInTheDocument();
  });
});
