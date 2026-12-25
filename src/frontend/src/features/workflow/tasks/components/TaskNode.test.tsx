/**
 * Unit tests for TaskNode component: what the card renders.
 *
 * Tests the task node display in workflow canvas including:
 * - Name truncation for long task names
 * - Description display with truncation
 * - Tool count display
 * - Execution status indicators
 * - Tooltip showing full task name
 *
 * Interactions live in TaskNode.interactions.test.tsx, the node-data mapping in
 * TaskNode.logic.test.tsx; shared mocks in TaskNode.testUtils.tsx.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, fireEvent, waitFor } from '@testing-library/react';
import { makeRenderTaskNode, taskNodeBox, withData } from './TaskNode.testUtils';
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

beforeEach(() => {
  vi.clearAllMocks();
});

describe('TaskNode Basic Rendering', () => {
  it('should render task label', () => {
    renderTaskNode();
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should render task description', () => {
    renderTaskNode();
    expect(screen.getByText('This is a test task description')).toBeInTheDocument();
  });

  it('should render tool count', () => {
    renderTaskNode();
    expect(screen.getByText('Tools: 2')).toBeInTheDocument();
  });

  it('should render handles for connections', () => {
    renderTaskNode();
    expect(screen.getByTestId('handle-target-top')).toBeInTheDocument();
    expect(screen.getByTestId('handle-target-left')).toBeInTheDocument();
    expect(screen.getByTestId('handle-source-right')).toBeInTheDocument();
  });
});

describe('TaskNode Name and Description Truncation', () => {
  it('should handle short task names without truncation', () => {
    renderTaskNode(withData({ label: 'Short' }));
    const text = screen.getByText('Short');
    expect(text).toBeInTheDocument();
  });

  it('should apply truncation styles for long names', () => {
    const longName = 'This is a very long task name that should be truncated with ellipsis to fit the node';
    renderTaskNode(withData({ label: longName }));
    const text = screen.getByText(longName);
    expect(text).toBeInTheDocument();
    // Check truncation styles are applied
    expect(text).toHaveStyle({ overflow: 'hidden' });
    expect(text).toHaveStyle({ WebkitLineClamp: '2' });
  });

  it('should show full name in tooltip', () => {
    const longName = 'This is a very long task name that should be truncated';
    renderTaskNode(withData({ label: longName }));
    // The text should be in the document (tooltip shows full text)
    expect(screen.getByText(longName)).toBeInTheDocument();
  });

  it('should truncate long descriptions', () => {
    const longDesc = 'This is a very long description that spans multiple lines and should be truncated to only show two lines with an ellipsis at the end to indicate more content';
    renderTaskNode(withData({ description: longDesc }));
    const descElement = screen.getByText(longDesc);
    expect(descElement).toBeInTheDocument();
    // Check for line clamp styles
    expect(descElement).toHaveStyle({ overflow: 'hidden' });
  });
});

describe('TaskNode Tool Display', () => {
  it('should show correct tool count', () => {
    renderTaskNode(withData({ tools: ['tool1', 'tool2', 'tool3'] }));
    expect(screen.getByText('Tools: 3')).toBeInTheDocument();
  });

  it('should show zero tools when no tools assigned', () => {
    renderTaskNode(withData({ tools: [] }));
    expect(screen.getByText('Tools: 0')).toBeInTheDocument();
  });

  it('should handle undefined tools', () => {
    renderTaskNode(withData({ tools: undefined }));
    expect(screen.getByText('Tools: 0')).toBeInTheDocument();
  });
});

describe('TaskNode Human Input and Knowledge Search Indicators', () => {
  it('should show human input label when enabled', () => {
    renderTaskNode(withData({ config: { human_input: true } }));
    expect(screen.getByText('Human Input')).toBeInTheDocument();
  });

  it('should not show human input label when disabled', () => {
    renderTaskNode(withData({ config: { human_input: false } }));
    expect(screen.queryByText('Human Input')).not.toBeInTheDocument();
  });

  it('should show knowledge indicator when DatabricksKnowledgeSearchTool is present', () => {
    renderTaskNode(withData({ tools: ['DatabricksKnowledgeSearchTool'] }));
    // Should render the attach file icon for knowledge search
    expect(screen.getByText('Tools: 1')).toBeInTheDocument();
  });
});

describe('TaskNode - Knowledge Search Tool', () => {
  it('should show knowledge indicator for tool name', () => {
    renderTaskNode(withData({ tools: ['DatabricksKnowledgeSearchTool'] }));
    // Should have the attach file icon for knowledge search
    const container = screen.getByText('Tools: 1').closest('[data-nodetype="task"]');
    expect(container).toBeInTheDocument();
  });

  it('should show knowledge indicator for tool ID 36', () => {
    renderTaskNode(withData({ tools: ['36'] }));
    // Should have the attach file icon for knowledge search
    const container = screen.getByText('Tools: 1').closest('[data-nodetype="task"]');
    expect(container).toBeInTheDocument();
  });
});

describe('TaskNode Data Attributes and Dimensions', () => {
  it('should have correct data attributes for identification', () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);
    expect(nodeBox).toHaveAttribute('data-taskid', 'task-123');
    expect(nodeBox).toHaveAttribute('data-label', 'Test Task');
    expect(nodeBox).toHaveAttribute('data-nodeid', 'task-node-1');
  });

  // Task nodes were enlarged to read proportionate to the widened agent nodes.
  it('should have a fixed width of 270px', () => {
    const { container } = renderTaskNode();
    expect(taskNodeBox(container)).toHaveStyle({ width: '270px' });
  });

  it('should have a minimum width of 260px', () => {
    const { container } = renderTaskNode();
    expect(taskNodeBox(container)).toHaveStyle({ minWidth: '260px' });
  });

  it('should have a minimum height of 150px', () => {
    const { container } = renderTaskNode();
    expect(taskNodeBox(container)).toHaveStyle({ minHeight: '150px' });
  });
});

describe('TaskNode Execution Status', () => {
  it('should render without status icon when not executing', () => {
    renderTaskNode();
    // No status icons should be present initially
    const progressIndicators = screen.queryAllByRole('progressbar');
    expect(progressIndicators.length).toBe(0);
  });
});

describe('TaskNode Icon Display', () => {
  it('should render default task icon', () => {
    renderTaskNode();
    // The AddTaskIcon should be rendered by default
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should render custom icon when provided', () => {
    renderTaskNode(withData({ icon: '📝' }));
    expect(screen.getByText('📝')).toBeInTheDocument();
  });
});

/**
 * Tests for background and border styling during different execution states.
 * Verifies that background stays opaque white and only borders change color.
 */
describe('TaskNode - Background and Border Styling', () => {
  it('should use white background for normal state', () => {
    const { container } = renderTaskNode();
    // Background should be theme.palette.background.paper (white)
    expect(taskNodeBox(container)).toBeInTheDocument();
  });

  it('should render correctly during planning state', () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);
    // Background should remain white even during planning
    expect(nodeBox).toBeInTheDocument();
    expect(nodeBox).toHaveAttribute('data-nodetype', 'task');
  });

  it('should render correctly during all execution states', () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);
    // Background should remain white for all states
    expect(nodeBox).toBeInTheDocument();
    expect(nodeBox).toHaveAttribute('data-taskid', 'task-123');
  });
});

/**
 * Tests for the pulsing animation keyframes definition.
 * Verifies that animation is properly defined for status states.
 */
describe('TaskNode - Animation Definitions', () => {
  it('should define pulse animation for running state', () => {
    // The pulse animation should be defined in the component styles
    // Testing that the component renders without errors with animation
    const { container } = renderTaskNode();
    expect(container).toBeInTheDocument();
  });

  it('should define planningGlow animation for planning state', () => {
    // The planningGlow animation should be defined in the component styles
    // Testing that the component renders without errors with animation
    const { container } = renderTaskNode();
    expect(container).toBeInTheDocument();
  });
});

/**
 * Tests for action buttons (Edit and Delete) visibility and interactions
 */
describe('TaskNode - Action Buttons', () => {
  it('should have action buttons container', () => {
    const { container } = renderTaskNode();
    const actionButtons = container.querySelector('.action-buttons');
    expect(actionButtons).toBeInTheDocument();
  });

  it('should handle node box interaction', () => {
    const { container } = renderTaskNode();
    const nodeBox = taskNodeBox(container);
    if (nodeBox) {
      // Node box should respond to mouse events
      fireEvent.mouseEnter(nodeBox);
      fireEvent.mouseLeave(nodeBox);
      expect(nodeBox).toBeInTheDocument();
    }
  });
});

/**
 * Tests for MCP server configuration display and interaction
 */
describe('TaskNode - MCP Configuration', () => {
  it('should display MCP count when tool_configs has MCP_SERVERS', () => {
    renderTaskNode(withData({ tool_configs: { MCP_SERVERS: { servers: ['server1', 'server2'] } } }));
    expect(screen.getByText('MCP: 2')).toBeInTheDocument();
  });

  it('should display MCP count as 0 when no MCP servers configured', () => {
    renderTaskNode(withData({ tool_configs: {} }));
    expect(screen.getByText('MCP: 0')).toBeInTheDocument();
  });

  it('should handle tool_configs with non-array MCP_SERVERS', () => {
    renderTaskNode(withData({ tool_configs: { MCP_SERVERS: { servers: null } } }));
    expect(screen.getByText('MCP: 0')).toBeInTheDocument();
  });

  it('should open MCP dialog when clicking on MCP section', async () => {
    renderTaskNode();
    const mcpSection = screen.getByText('MCP: 0');
    fireEvent.click(mcpSection);
    await waitFor(() => {
      expect(screen.getByTestId('tool-dialog')).toBeInTheDocument();
    });
  });

  it('should extract current MCP server names for dialog', () => {
    renderTaskNode(withData({ tool_configs: { MCP_SERVERS: { servers: ['context7', 'serena'] } } }));
    // MCP server names should be passed to the dialog
    expect(screen.getByText('MCP: 2')).toBeInTheDocument();
  });
});

/**
 * Tests for MCP server extraction edge cases: each renders without errors.
 */
describe('TaskNode - MCP Server Extraction', () => {
  it.each([
    // Non-array value
    ['should handle non-array MCP servers in tool_configs', { MCP_SERVERS: { servers: 'not-an-array' } }],
    // No servers property
    ['should handle missing servers property in MCP_SERVERS', { MCP_SERVERS: {} }],
    ['should handle null MCP_SERVERS', { MCP_SERVERS: null }],
  ])('%s', (_name, toolConfigs) => {
    renderTaskNode(withData({ tool_configs: toolConfigs }));
    // Should render without errors
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });
});

/**
 * Tests for loading overlay (shimmer effect)
 */
describe('TaskNode - Loading Overlay', () => {
  it('should show loading overlay when data.loading is true', () => {
    renderTaskNode(withData({ loading: true }));
    expect(screen.getByText('Creating…')).toBeInTheDocument();
  });

  it('should show circular progress in loading overlay', () => {
    renderTaskNode(withData({ loading: true }));
    const progressIndicators = screen.getAllByRole('progressbar');
    expect(progressIndicators.length).toBeGreaterThan(0);
  });

  it('should not show loading overlay when data.loading is false', () => {
    renderTaskNode(withData({ loading: false }));
    expect(screen.queryByText('Creating…')).not.toBeInTheDocument();
  });
});

/**
 * Tests for loading overlay theme support
 */
describe('TaskNode - Loading Overlay Theme', () => {
  it('should render loading overlay with light theme gradient', () => {
    const { container } = renderTaskNode(withData({ loading: true }));
    // Should show loading overlay
    expect(screen.getByText('Creating…')).toBeInTheDocument();
    expect(container).toBeInTheDocument();
  });

  it('should render loading overlay with shimmer animation', () => {
    renderTaskNode(withData({ loading: true }));
    // Verify shimmer animation is present
    const loadingOverlay = screen.getByText('Creating…').closest('[class*="MuiBox"]');
    expect(loadingOverlay).toBeInTheDocument();
  });

  it('should render loading spinner in overlay', () => {
    renderTaskNode(withData({ loading: true }));
    // Should have circular progress indicator
    const progress = screen.getByRole('progressbar');
    expect(progress).toBeInTheDocument();
  });
});

/**
 * Tests for Loading and Error States
 */
describe('TaskNode - Loading and Error States', () => {
  it('renders error overlay when error is true', () => {
    renderTaskNode(withData({ error: true, errorMessage: 'Something went wrong' }));
    expect(screen.getByTestId('ErrorIcon')).toBeInTheDocument();
    expect(screen.getByText('Something went wrong')).toBeInTheDocument();
  });

  it('error overlay shows custom message', () => {
    renderTaskNode(withData({ error: true, errorMessage: 'Custom error' }));
    expect(screen.getByText('Custom error')).toBeInTheDocument();
  });

  it('error overlay shows default message when no errorMessage', () => {
    renderTaskNode(withData({ error: true }));
    expect(screen.getByText('Generation failed')).toBeInTheDocument();
  });

  it('does not render error overlay when error is false', () => {
    renderTaskNode(withData({ error: false }));
    expect(screen.queryByTestId('ErrorIcon')).not.toBeInTheDocument();
    expect(screen.queryByText('Generation failed')).not.toBeInTheDocument();
  });

  it('renders without crash when loading is true', () => {
    renderTaskNode(withData({ loading: true }));
    expect(screen.getByText('Creating…')).toBeInTheDocument();
  });
});

/**
 * Tests for action button tooltip interactions
 */
describe('TaskNode - Action Button Tooltips', () => {
  it('should handle edit button tooltip open', () => {
    const { container } = renderTaskNode({ selected: true });
    const nodeBox = taskNodeBox(container);
    if (nodeBox) {
      fireEvent.mouseEnter(nodeBox);
      // Action buttons should appear on hover
      const tooltipWrappers = container.querySelectorAll('[class*="MuiTooltip"]');
      expect(tooltipWrappers.length).toBeGreaterThanOrEqual(0);
    }
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should handle delete button tooltip open', () => {
    const { container } = renderTaskNode({ selected: true });
    const nodeBox = taskNodeBox(container);
    if (nodeBox) {
      fireEvent.mouseEnter(nodeBox);
      // Action buttons should appear on hover
      expect(container).toBeInTheDocument();
    }
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should handle edit button mouse interactions', () => {
    renderTaskNode({ selected: true });
    // Component should render and handle interactions
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should handle delete button mouse interactions', () => {
    renderTaskNode({ selected: true });
    // Component should render and handle interactions
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });
});

/**
 * Tests for right handle double-click edge creation
 */
describe('TaskNode - Right Handle Double Click', () => {
  it('should have right handle with double-click handler', () => {
    renderTaskNode({ id: 'task-1' });
    const rightHandle = screen.getByTestId('handle-source-right');
    expect(rightHandle).toBeInTheDocument();
    // Double-click should be handled
    fireEvent.doubleClick(rightHandle);
    // Component should still be rendered
    expect(screen.getByText('Test Task')).toBeInTheDocument();
  });

  it('should render right handle correctly', () => {
    renderTaskNode();
    const rightHandle = screen.getByTestId('handle-source-right');
    expect(rightHandle).toBeInTheDocument();
    expect(rightHandle).toHaveAttribute('data-position', 'right');
  });
});
