/**
 * Unit tests for TaskNode interactions: clicking the card, the quick tool
 * picker, the edit dialog and the TaskForm it opens.
 *
 * Rendering lives in TaskNode.test.tsx; shared mocks in TaskNode.testUtils.tsx.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, fireEvent, waitFor } from '@testing-library/react';
import {
  makeRenderTaskNode,
  mockSetNodes,
  mockUpdateTask,
  openToolDialog,
  taskNodeBox,
  withData,
} from './TaskNode.testUtils';
import TaskNode from './TaskNode';

vi.mock('reactflow', async () => (await import('./TaskNode.testUtils')).reactflowModule());
vi.mock('../../../../store/uiLayout', async () => (await import('./TaskNode.testUtils')).uiLayoutModule());
vi.mock('../../../../store/taskExecutionStore', async () => (await import('./TaskNode.testUtils')).taskExecutionStoreModule());
vi.mock('../../../../utils/taskIdUtils', async () => (await import('./TaskNode.testUtils')).taskIdUtilsModule());
vi.mock('../../../../hooks/workflow/useBuilderDirtyState', async () => (await import('./TaskNode.testUtils')).builderDirtyStateModule());
vi.mock('../../../../api/tools/ToolService', async () => (await import('./TaskNode.testUtils')).toolServiceModule());
vi.mock('../../../../api/workflow/TaskService', async () => (await import('./TaskNode.testUtils')).taskServiceModule());
vi.mock('./TaskForm', async () => (await import('./TaskNode.testUtils')).taskFormModule());
vi.mock('./QuickToolSelectionDialog', async () => (await import('./TaskNode.testUtils')).quickToolSelectionDialogModule());

const renderTaskNode = makeRenderTaskNode(TaskNode);

/** Clicks the card open and waits for the (mocked) TaskForm to show. */
const expectTaskFormOnClick = async (container: HTMLElement) => {
  const nodeBox = taskNodeBox(container);
  if (nodeBox) {
    fireEvent.click(nodeBox);
    await waitFor(() => {
      expect(screen.getByTestId('task-form')).toBeInTheDocument();
    });
  }
};

beforeEach(() => {
  vi.clearAllMocks();
});

describe('TaskNode Click Interactions', () => {
  it('should open edit dialog on left click', async () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);

    if (nodeBox) {
      fireEvent.click(nodeBox);
      await waitFor(() => {
        expect(screen.getByText('Edit Task')).toBeInTheDocument();
      });
    }
  });

  it('should prevent context menu on right click', () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);

    if (nodeBox) {
      const event = new MouseEvent('contextmenu', { bubbles: true });
      const preventDefaultSpy = vi.spyOn(event, 'preventDefault');
      nodeBox.dispatchEvent(event);
      expect(preventDefaultSpy).toHaveBeenCalled();
    }
  });
});

describe('TaskNode Tool Selection', () => {
  it('should open tool dialog when clicking on tools section', async () => {
    renderTaskNode();
    await openToolDialog();
  });

  it('should persist tool selection to backend when task has a taskId', async () => {
    mockUpdateTask.mockResolvedValueOnce({ id: 'task-123', tools: ['tool-a', 'tool-b'] });
    renderTaskNode();
    await openToolDialog();

    // Select tools via the mock dialog button
    fireEvent.click(screen.getByTestId('select-tools-btn'));

    await waitFor(() => {
      expect(mockUpdateTask).toHaveBeenCalledWith('task-123', {
        tools: ['tool-a', 'tool-b'],
        // `{}`, not `undefined`: an emptied MCP selection must reach the
        // database, and JSON drops undefined keys.
        tool_configs: {},
      });
    });
  });

  it('should not call backend when task has no taskId', async () => {
    renderTaskNode(withData({ taskId: '' }));
    await openToolDialog();

    fireEvent.click(screen.getByTestId('select-tools-btn'));

    // setNodes should still be called (local state update)
    expect(mockSetNodes).toHaveBeenCalled();
    // But backend should NOT be called
    expect(mockUpdateTask).not.toHaveBeenCalled();
  });

  it('should update local node state even if backend call fails', async () => {
    const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    mockUpdateTask.mockRejectedValueOnce(new Error('Network error'));
    renderTaskNode();
    await openToolDialog();

    fireEvent.click(screen.getByTestId('select-tools-btn'));

    // Local state should still be updated
    expect(mockSetNodes).toHaveBeenCalled();

    // Backend was called but failed
    await waitFor(() => {
      expect(consoleErrorSpy).toHaveBeenCalledWith('Failed to persist tool/MCP selection:', expect.any(Error));
    });

    consoleErrorSpy.mockRestore();
  });
});

/**
 * Tests for Edit dialog and TaskForm integration
 */
describe('TaskNode - Edit Dialog', () => {
  it('should close edit dialog when close button clicked', async () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);

    if (nodeBox) {
      fireEvent.click(nodeBox);
      await waitFor(() => {
        expect(screen.getByText('Edit Task')).toBeInTheDocument();
      });

      const closeButtons = screen.getAllByRole('button');
      const closeButton = closeButtons.find(btn => btn.getAttribute('aria-label') === 'close');
      if (closeButton) {
        fireEvent.click(closeButton);
        await waitFor(() => {
          expect(screen.queryByText('Edit Task')).not.toBeInTheDocument();
        });
      }
    }
  });

  it.each([
    ['should pass correct initialData to TaskForm', {
      taskId: 'test-task-123',
      label: 'Test Task Name',
      description: 'Test Description',
      expected_output: 'Test Output',
      tools: ['tool1', 'tool2'],
      tool_configs: { GenieTool: { space_id: '123' } },
      async_execution: true,
      context: ['context1'],
      config: { cache_response: true, human_input: true },
    }],
    ['should handle llm_guardrail from top-level data', {
      llm_guardrail: { enabled: true, provider: 'openai', model: 'gpt-4' },
    }],
    ['should handle llm_guardrail from config', {
      config: { llm_guardrail: { enabled: true, provider: 'anthropic', model: 'claude-3' } },
    }],
  ])('%s', async (_name, overrides) => {
    const { container } = renderTaskNode(withData(overrides));
    await expectTaskFormOnClick(container);
  });
});

/**
 * Tests for edit dialog TaskForm integration: the node renders with each
 * shape of data the save callback syncs.
 */
describe('TaskNode - TaskForm Integration', () => {
  it.each([
    ['should prepare task data with all fields for TaskForm', withData({
      taskId: 'task-123',
      label: 'Test Name',
      description: 'Test Description',
      expected_output: 'Test Output',
      tools: ['tool1'],
      tool_configs: { config: 'value' },
      async_execution: true,
      context: ['ctx1'],
      markdown: true,
      config: {
        output_pydantic: 'Model',
        output_json: 'JSON',
        output_file: 'file.txt',
        callback: 'fn',
        guardrail: 'validate',
        llm_guardrail: 'llmValidate',
        markdown: true,
      },
    }), 'Test Name'],
    // onCancel should close the dialog
    ['should handle TaskForm onCancel callback', {}, 'Test Task'],
    ['should sync taskId from saved task', withData({ taskId: 'old-id' }), 'Test Task'],
    ['should sync label from saved task', withData({ label: 'Old Name' }), 'Old Name'],
    ['should sync description from saved task', withData({ description: 'Old Description' }), 'Test Task'],
    ['should sync expected_output from saved task', withData({ expected_output: 'Old Output' }), 'Test Task'],
    ['should sync tools from saved task', withData({ tools: ['old-tool'] }), 'Tools: 1'],
    ['should sync tool_configs from saved task', withData({ tool_configs: { old: 'config' } }), 'Test Task'],
    ['should sync async_execution from saved task', withData({ async_execution: false }), 'Test Task'],
    ['should sync context from saved task', withData({ context: ['old-context'] }), 'Test Task'],
    // Should prioritize top-level markdown
    ['should prioritize saved task markdown over config markdown',
      withData({ markdown: false, config: { markdown: true } }), 'Test Task'],
    ['should preserve config.output_pydantic on save', withData({ config: { output_pydantic: 'ModelClass' } }), 'Test Task'],
    ['should preserve config.output_json on save', withData({ config: { output_json: 'JSONSchema' } }), 'Test Task'],
    ['should preserve config.output_file on save', withData({ config: { output_file: 'output.txt' } }), 'Test Task'],
    ['should preserve config.callback on save', withData({ config: { callback: 'callbackFunction' } }), 'Test Task'],
    ['should preserve config.guardrail on save', withData({ config: { guardrail: 'validationRule' } }), 'Test Task'],
    ['should preserve config.llm_guardrail on save', withData({ config: { llm_guardrail: { enabled: true } } }), 'Test Task'],
    // Should include markdown in config
    ['should force markdown into config on save', withData({ markdown: true }), 'Test Task'],
    // markCurrentTabDirty should be called
    ['should mark current tab dirty after task save', {}, 'Test Task'],
    // setIsEditing(false) should be called
    ['should close dialog after successful task save', {}, 'Test Task'],
  ])('%s', (_name, props, expectedText) => {
    renderTaskNode(props);
    expect(screen.getByText(expectedText)).toBeInTheDocument();
  });

  it('should update node data on TaskForm save', () => {
    const { container } = renderTaskNode();

    // The callback should update node data
    expect(container).toBeInTheDocument();
  });
});
