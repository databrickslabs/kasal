/**
 * Shared mocks, fixtures and helpers for the TaskNode test files.
 *
 * Each test file registers the module mocks with
 * `vi.mock(path, async () => (await import('./TaskNode.testUtils')).xxxModule())`.
 * This module must not import TaskNode itself: the factories load it while
 * TaskNode's imports resolve.
 */
import React from 'react';
// The DOM matchers the helpers assert with (setupTests registers them for test files).
import '@testing-library/jest-dom/vitest';
import { vi, expect } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { ThemeProvider, createTheme } from '@mui/material';

export const mockSetNodes = vi.fn();
export const mockUpdateTask = vi.fn((): Promise<unknown> => Promise.resolve({ id: 'task-123', tools: [] }));

/* ------------------------------------------------------------------ */
/* Module factories                                                    */
/* ------------------------------------------------------------------ */

export const reactflowModule = () => ({
  Handle: ({ position, type, id, style }: { position: string; type: string; id: string; style?: object }) => (
    <div data-testid={`handle-${type}-${id || position}`} data-position={position} style={style} />
  ),
  Position: {
    Top: 'top',
    Bottom: 'bottom',
    Left: 'left',
    Right: 'right',
  },
  useReactFlow: () => ({
    setNodes: mockSetNodes,
    setEdges: vi.fn(),
    getNodes: vi.fn(() => []),
    getEdges: vi.fn(() => []),
  }),
});

export const uiLayoutModule = () => ({
  useUILayoutStore: vi.fn((selector: (s: { layoutOrientation: string }) => unknown) => {
    const state = { layoutOrientation: 'vertical' };
    return selector(state);
  }),
});

export const taskExecutionStoreModule = () => ({
  useTaskExecutionStore: vi.fn((selector: (s: { taskStates: Map<string, unknown> }) => unknown) => {
    const state = {
      taskStates: new Map(),
      getTaskStatus: vi.fn(() => null),
    };
    return selector(state);
  }),
});

export const taskIdUtilsModule = () => ({
  findTaskStoreKey: vi.fn(() => null),
});

export const builderDirtyStateModule = () => ({
  useBuilderDirtyState: () => ({
    markCurrentTabDirty: vi.fn(),
  }),
});

export const toolServiceModule = () => ({
  ToolService: {
    listEnabledTools: vi.fn(() => Promise.resolve([])),
  },
  Tool: {},
});

export const taskServiceModule = () => ({
  Task: {},
  TaskService: {
    updateTask: (...args: unknown[]) => mockUpdateTask(...(args as [])),
  },
});

export const taskFormModule = () => ({
  default: () => <div data-testid="task-form">Task Form</div>,
});

export const quickToolSelectionDialogModule = () => ({
  default: ({ open, onApply }: { open: boolean; onApply: (tools: string[], mcpServers: string[]) => void }) =>
    open ? (
      <div data-testid="tool-dialog">
        <button data-testid="select-tools-btn" onClick={() => onApply(['tool-a', 'tool-b'], [])}>
          Select Tools
        </button>
      </div>
    ) : null,
});

/* ------------------------------------------------------------------ */
/* Fixtures and helpers                                                */
/* ------------------------------------------------------------------ */

export const theme = createTheme();

export const defaultProps = {
  id: 'task-node-1',
  data: {
    label: 'Test Task',
    description: 'This is a test task description',
    expected_output: 'Expected output',
    tools: ['tool1', 'tool2'],
    taskId: 'task-123',
    config: {
      human_input: false,
    },
  },
};

type TaskNodeComponent = React.ComponentType<typeof defaultProps>;

/** A render helper bound to the TaskNode under test. */
export const makeRenderTaskNode = (TaskNode: TaskNodeComponent) => (props = {}) => {
  const mergedProps = { ...defaultProps, ...props };
  return render(
    <ThemeProvider theme={theme}>
      <TaskNode {...mergedProps} />
    </ThemeProvider>
  );
};

/** Props whose data is the default task data with `overrides` laid over it. */
export const withData = (overrides: Record<string, unknown>) => ({
  data: { ...defaultProps.data, ...overrides },
});

/** The task card's root element. */
export const taskNodeBox = (container: HTMLElement) => container.querySelector('[data-nodetype="task"]');

/** Opens the quick tool picker from the "Tools: n" chip. */
export const openToolDialog = async (chipText: string = 'Tools: 2') => {
  fireEvent.click(screen.getByText(chipText));
  await waitFor(() => {
    expect(screen.getByTestId('tool-dialog')).toBeInTheDocument();
  });
};
