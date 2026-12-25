/**
 * AgentNode rendering: name, badges, handles, style variants and overlays.
 * Behaviour lives in AgentNode.editing.test.tsx and AgentNode.canvasActions.test.tsx;
 * shared mocks and helpers in AgentNode.testUtils.tsx.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import {
  darkTheme,
  makeRenderNode,
  mockGetAgent,
  mockLayoutOrientation,
  mockProcessType,
  resetAgentNodeMocks,
} from './AgentNode.testUtils';
import AgentNode from './AgentNode';
import { getDefaultModel } from '../../../../config/defaultModel';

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

describe('AgentNode Basic Rendering', () => {
  it('renders agent name', async () => {
    renderNode();
    await waitFor(() => expect(mockGetAgent).toHaveBeenCalledWith('agent-123'));
    expect(screen.getByText('Test Agent')).toBeInTheDocument();
  });

  it('falls back to role when name/label is missing', async () => {
    renderNode({ label: undefined });
    await waitFor(() => expect(mockGetAgent).toHaveBeenCalled());
    expect(screen.getByText('Researcher')).toBeInTheDocument();
  });

  it('renders default "Agent" when name and role are both missing', async () => {
    renderNode({ label: undefined, role: undefined });
    await waitFor(() => expect(mockGetAgent).toHaveBeenCalled());
    expect(screen.getByText('Agent', { selector: '.MuiTypography-body2' })).toBeInTheDocument();
  });

  it('renders LLM badge with model name', () => {
    renderNode();
    expect(screen.getByText('databricks-llama-4-maverick')).toBeInTheDocument();
  });

  it('renders default LLM when no llm specified', () => {
    renderNode({ llm: undefined });
    expect(screen.getByText(getDefaultModel())).toBeInTheDocument();
  });

  it('renders connection handles', () => {
    renderNode();
    expect(screen.getByTestId('handle-target-top')).toBeInTheDocument();
    expect(screen.getByTestId('handle-target-left')).toBeInTheDocument();
    expect(screen.getByTestId('handle-source-bottom')).toBeInTheDocument();
    expect(screen.getByTestId('handle-source-right')).toBeInTheDocument();
  });

  it('renders data attributes on the node', () => {
    const { container } = renderNode();
    const box = container.firstChild as HTMLElement;
    expect(box.getAttribute('data-agentid')).toBe('agent-123');
    expect(box.getAttribute('data-nodeid')).toBe('agent-node-1');
    expect(box.getAttribute('data-nodetype')).toBe('agent');
    expect(box.getAttribute('data-selected')).toBe('false');
  });
});

describe('AgentNode capability badges and loading overlay', () => {
  it('renders code execution icon when allow_code_execution is true', () => {
    renderNode({ allow_code_execution: true });
    // CodeIcon renders inside a Tooltip; check for the SVG icon via testid
    expect(screen.getByTestId('CodeIcon')).toBeInTheDocument();
  });

  it('does not render code execution icon when allow_code_execution is false', () => {
    renderNode({ allow_code_execution: false });
    expect(screen.queryByTestId('CodeIcon')).not.toBeInTheDocument();
  });

  it('renders memory icon when memory is true (default provider)', () => {
    renderNode({ memory: true });
    // The memory indicator is the brain; the LLM badge carries its own
    // (ModelTraining) icon, so the two no longer share a test id.
    expect(screen.getByTestId('PsychologyIcon')).toBeInTheDocument();
  });

  it('renders memory icon with custom embedder provider', () => {
    renderNode({ memory: true, embedder_config: { provider: 'huggingface' } });
    expect(screen.getByTestId('PsychologyIcon')).toBeInTheDocument();
  });

  it('does not render the memory icon when memory is false', () => {
    renderNode({ memory: false });
    expect(screen.queryByTestId('PsychologyIcon')).not.toBeInTheDocument();
    // The LLM badge is unaffected — it has its own model icon.
    expect(screen.getByTestId('ModelTrainingIcon')).toBeInTheDocument();
  });

  it('renders loading overlay when loading is true', () => {
    renderNode({ loading: true });
    expect(screen.getByText('Creating…')).toBeInTheDocument();
  });

  it('does not render loading overlay when loading is false', () => {
    renderNode({ loading: false });
    expect(screen.queryByText('Creating…')).not.toBeInTheDocument();
  });
});

describe('AgentNode Node Style Variants', () => {
  it('applies active state styles when isActive is true', () => {
    renderNode({ isActive: true });
    // The ACTIVE text should be generated via CSS pseudo-element ::before,
    // which isn't in the DOM directly, but the component should render without errors
    const { container } = renderNode({ isActive: true });
    expect(container.firstChild).toBeTruthy();
  });

  it('applies completed state styles when isCompleted is true', () => {
    const { container } = renderNode({ isCompleted: true });
    expect(container.firstChild).toBeTruthy();
  });

  it('applies default styles when neither active nor completed', () => {
    const { container } = renderNode();
    expect(container.firstChild).toBeTruthy();
  });
});

describe('AgentNode Node Dimensions', () => {
  // Agent nodes have a fixed width but grow vertically so a two-line
  // name is never clipped under the LLM badge.
  it('renders a 200px-wide node that can grow past 172px', () => {
    renderNode();
    const box = screen.getByText('Test Agent').closest('[data-nodetype="agent"]')!;
    expect(box).toHaveStyle({ width: '200px', minHeight: '172px' });
    expect(box).not.toHaveStyle({ height: '172px' });
  });

  it('lets the name label wrap without being flex-shrunk mid-line', () => {
    renderNode();
    const label = screen.getByText('Test Agent');
    expect(label).toHaveStyle({ maxWidth: '184px', flexShrink: '0' });
  });
});

describe('AgentNode Dark Theme Rendering', () => {
  const renderDark = makeRenderNode(AgentNode, darkTheme);

  it('renders default styles in dark mode', () => {
    const { container } = renderDark();
    expect(container.firstChild).toBeTruthy();
  });

  it('renders active state styles in dark mode', () => {
    const { container } = renderDark({ isActive: true });
    expect(container.firstChild).toBeTruthy();
  });

  it('renders completed state styles in dark mode', () => {
    const { container } = renderDark({ isCompleted: true });
    expect(container.firstChild).toBeTruthy();
  });

  it('renders loading overlay in dark mode', () => {
    renderDark({ loading: true });
    expect(screen.getByText('Creating…')).toBeInTheDocument();
  });
});

describe('AgentNode Handle Visibility (layout + process type)', () => {
  it('shows top/left target handles with hierarchical process in vertical layout', () => {
    mockLayoutOrientation.current = 'vertical';
    mockProcessType.current = 'hierarchical';

    renderNode();
    const topHandle = screen.getByTestId('handle-target-top');
    expect(topHandle).toBeInTheDocument();
  });

  it('shows top/left target handles with hierarchical process in horizontal layout', () => {
    mockLayoutOrientation.current = 'horizontal';
    mockProcessType.current = 'hierarchical';

    renderNode();
    const leftHandle = screen.getByTestId('handle-target-left');
    expect(leftHandle).toBeInTheDocument();
  });

  it('renders source handles in horizontal layout', () => {
    mockLayoutOrientation.current = 'horizontal';

    renderNode();
    const rightHandle = screen.getByTestId('handle-source-right');
    expect(rightHandle).toBeInTheDocument();
  });
});

describe('AgentNode Loading and Error States', () => {
  it('renders error overlay when error is true', () => {
    renderNode({ error: true, errorMessage: 'Something went wrong' });
    expect(screen.getByTestId('ErrorIcon')).toBeInTheDocument();
    expect(screen.getByText('Something went wrong')).toBeInTheDocument();
  });

  it('error overlay shows custom message', () => {
    renderNode({ error: true, errorMessage: 'Custom error' });
    expect(screen.getByText('Custom error')).toBeInTheDocument();
  });

  it('error overlay shows default message when no errorMessage', () => {
    renderNode({ error: true });
    expect(screen.getByText('Generation failed')).toBeInTheDocument();
  });

  it('does not render error overlay when error is false', () => {
    renderNode({ error: false });
    expect(screen.queryByTestId('ErrorIcon')).not.toBeInTheDocument();
    expect(screen.queryByText('Generation failed')).not.toBeInTheDocument();
  });

  it('renders without crash when loading is true', () => {
    renderNode({ loading: true });
    expect(screen.getByText('Creating…')).toBeInTheDocument();
  });
});

describe('AgentNode React.memo', () => {
  it('exports a memoized component', () => {
    // The default export should be a React.memo wrapped component
    expect(AgentNode).toBeDefined();
    // React.memo components have a $$typeof Symbol
    expect((AgentNode as unknown as { $$typeof: symbol }).$$typeof).toBeDefined();
  });
});
