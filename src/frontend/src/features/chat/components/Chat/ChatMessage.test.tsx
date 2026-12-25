/**
 * ChatMessage tests: roles, rich-content routing, trace pills, the a2ui
 * preview-pane note and attached images. The generated-crew card
 * (generation_complete, save bookmark, Genie run) is in
 * ChatMessage.generationCard.test.tsx.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, fireEvent, within } from '@testing-library/react';
import { useExecutionStore } from '../../store/executionStore';
import { appState, msg } from './ChatMessage.testUtils';

// Mock leaf children so we isolate ChatMessage's routing logic. The stand-ins
// and factories live in ChatMessage.testUtils.
const { mocks } = await vi.hoisted(() => import('./ChatMessage.testUtils'));
vi.mock('./MessageContent', () => mocks.messageContent());
vi.mock('../Cards/AgentCard', () => mocks.agentCard());
vi.mock('../Cards/TaskCard', () => mocks.taskCard());
vi.mock('../Cards/CrewListCard', () => mocks.crewListCard());
vi.mock('../Cards/FlowListCard', () => mocks.flowListCard());
vi.mock('../Cards/CrewDetailCard', () => mocks.crewDetailCard());
vi.mock('../Cards/FlowDetailCard', () => mocks.flowDetailCard());
vi.mock('../Cards/HelpCard', () => mocks.helpCard());
vi.mock('../Cards/GenieSpaceSelector', () => mocks.genieSpaceSelector());
vi.mock('../Cards/CrewActionsBar', () => mocks.crewActionsBar());
vi.mock('../Cards/GenieSpacePrompt', () => mocks.genieSpacePrompt());
vi.mock('../Cards/InputVariablesPrompt', () => mocks.inputVariablesPrompt());
vi.mock('../../../../shared/a2ui/index', () => mocks.a2ui());
vi.mock('../../hooks/useA2uiThemes', () => mocks.a2uiThemes());
vi.mock('../../store/appStore', () => mocks.appStore());

import ChatMessage from './ChatMessage';

beforeEach(() => {
  appState.toolNameMap = {};
});

describe('ChatMessage — roles', () => {
  it('renders a user bubble', () => {
    render(<ChatMessage message={msg({ role: 'user', content: 'hi user' })} />);
    expect(screen.getByText('hi user')).toBeInTheDocument();
  });
  it('renders attachment chips on a user message', () => {
    render(
      <ChatMessage
        message={msg({ role: 'user', content: 'analyze these', attachments: ['a.txt', 'b.pdf'] })}
      />,
    );
    expect(screen.getByText('analyze these')).toBeInTheDocument();
    expect(screen.getByText('a.txt')).toBeInTheDocument();
    expect(screen.getByText('b.pdf')).toBeInTheDocument();
  });
  it('renders a system pill', () => {
    render(<ChatMessage message={msg({ role: 'system', content: 'system note' })} />);
    expect(screen.getByText('system note')).toBeInTheDocument();
  });
  it('renders an assistant message with streaming indicator', () => {
    render(<ChatMessage message={msg({ role: 'assistant', content: 'thinking', isStreaming: true })} />);
    expect(screen.getByTestId('content')).toHaveTextContent('thinking');
  });
  it('renders an assistant message without rich content when no resultType', () => {
    render(<ChatMessage message={msg({ content: 'plain' })} />);
    expect(screen.getByTestId('content')).toHaveTextContent('plain');
    expect(screen.queryByTestId('agent-card')).not.toBeInTheDocument();
  });
});

describe('ChatMessage — crew actions and prompt routing', () => {
  it('crew_actions -> CrewActionsBar with the message id', () => {
    render(
      <ChatMessage
        message={msg({ id: 'm-7', resultType: 'crew_actions', resultData: { agents: [] } })}
      />,
    );
    expect(screen.getByTestId('crew-actions-bar')).toHaveTextContent('m-7');
  });
  it('genie_space_prompt -> GenieSpacePrompt', () => {
    render(
      <ChatMessage
        message={msg({ resultType: 'genie_space_prompt', resultData: { agents: [] } })}
      />,
    );
    expect(screen.getByTestId('genie-space-prompt')).toBeInTheDocument();
  });
  it('input_variables -> InputVariablesPrompt wiring onSubmitVariables with the message id', () => {
    const onSubmitVariables = vi.fn();
    render(
      <ChatMessage
        message={msg({
          id: 'm-9',
          resultType: 'input_variables',
          resultData: { variables: [{ name: 'topic', required: true }] },
        })}
        onSubmitVariables={onSubmitVariables}
      />,
    );
    fireEvent.click(screen.getByTestId('input-vars-prompt'));
    expect(onSubmitVariables).toHaveBeenCalledWith('m-9', { topic: 'AI' });
  });
  it('input_variables without variables renders nothing', () => {
    render(
      <ChatMessage message={msg({ resultType: 'input_variables', resultData: {} })} />,
    );
    expect(screen.queryByTestId('input-vars-prompt')).toBeNull();
  });
  it('input_variables without an onSubmitVariables handler submits safely', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'input_variables',
          resultData: { variables: [{ name: 'topic' }] },
        })}
      />,
    );
    fireEvent.click(screen.getByTestId('input-vars-prompt'));
  });
});

describe('ChatMessage — agent, task and catalog list routing', () => {
  it('agent -> AgentCard', () => {
    render(<ChatMessage message={msg({ resultType: 'agent', resultData: { role: 'r' } })} />);
    expect(screen.getByTestId('agent-card')).toBeInTheDocument();
  });
  it('task -> TaskCard', () => {
    render(<ChatMessage message={msg({ resultType: 'task', resultData: { description: 'd' } })} />);
    expect(screen.getByTestId('task-card')).toBeInTheDocument();
  });
  it('catalog_list -> CrewListCard fires onCommand', () => {
    const onCommand = vi.fn();
    render(<ChatMessage message={msg({ resultType: 'catalog_list', resultData: { crews: [] } })} onCommand={onCommand} />);
    fireEvent.click(screen.getByTestId('crew-list'));
    expect(onCommand).toHaveBeenCalled();
  });
  it('catalog_load with plan -> renders the generated-style crew card (no bookmark, no crew-detail)', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'catalog_load',
          resultData: {
            plan: {
              id: 'p',
              name: 'My Crew',
              nodes: [{ id: 'agent-1', type: 'agentNode', data: { agentId: '1', label: 'Analyst', role: 'Data Analyst' } }],
              edges: [],
            },
          },
        })}
      />,
    );
    // Loaded crews render like generated crews (agent shown), not the technical
    // CrewDetailCard, and carry no save bookmark (they're already in the catalog).
    expect(screen.getByText('Analyst')).toBeInTheDocument();
    expect(screen.queryByTestId('crew-detail')).toBeNull();
  });
});

describe('ChatMessage — catalog_load plan conversion', () => {
  it('catalog_load with plan converts nodes/edges to agents + tasks, exercising every name/id fallback', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'catalog_load',
          resultData: {
            plan: {
              id: 'p',
              name: 'My Crew',
              nodes: [
                // agent named via `label`, identified by `agentId`, full fields
                { id: 'agent-1', type: 'agentNode', data: { agentId: '1', label: 'Analyst', role: 'Data Analyst', goal: 'g', backstory: 'bg', tools: ['t1'] } },
                // agent with NO label → name falls back to `name`; id falls back to `id`
                { id: 'agent-2', type: 'agentNode', data: { id: '2', name: 'Writer' } },
                // agent with NO label/name → name falls back to `role`
                { id: 'agent-3', type: 'agentNode', data: { role: 'Reviewer' } },
                // agent with NO data at all → `n.data || {}` right side; name '' fallback
                { id: 'agent-4', type: 'agentNode' },
                // task owned by agent-1 via the agent-…→task-… edge; named via `label`
                { id: 'task-1', type: 'taskNode', data: { taskId: 't1', label: 'Crunch Numbers', description: 'd', expected_output: 'o', tools: ['t2'] } },
                // task with NO label → name falls back to `name`; orphan (no owning edge)
                { id: 'task-2', type: 'taskNode', data: { name: 'Lonely Task' } },
                // task with NO data at all → `n.data || {}` right side; name '' fallback; orphan
                { id: 'task-3', type: 'taskNode' },
                // a non-agent/non-task node is skipped by both loops
                { id: 'other-1', type: 'noteNode', data: { label: 'ignore me' } },
              ],
              edges: [
                { source: 'agent-1', target: 'task-1' },
                // edge with NO source → `e.source || ''` right side (still ignored for task-2)
                { target: 'task-2' },
                // a non-agent source edge into task-2 is ignored (stays orphan)
                { source: 'note-1', target: 'task-2' },
              ],
            },
          },
        })}
      />,
    );
    // Agent names render across all fallbacks; the linked + orphan tasks render too.
    expect(screen.getByText('Analyst')).toBeInTheDocument();
    expect(screen.getByText('Writer')).toBeInTheDocument();
    expect(screen.getByText('Reviewer')).toBeInTheDocument();
    expect(screen.getByText('Crunch Numbers')).toBeInTheDocument();
    expect(screen.getByText('Lonely Task')).toBeInTheDocument();
    // Orphan tasks (no owning agent) land under the "Other tasks" group.
    expect(screen.getByText('Other tasks')).toBeInTheDocument();
    expect(screen.queryByTestId('crew-detail')).toBeNull();
  });
});

describe('ChatMessage — catalog_load fallbacks and flow routing', () => {
  it('catalog_load with an empty plan (no nodes/edges) renders the generated card with no agents/tasks', () => {
    // `plan` is truthy but has neither nodes nor edges → planToGenerationData hits
    // the `plan?.nodes || []` / `plan?.edges || []` fallbacks and yields empty lists.
    render(<ChatMessage message={msg({ resultType: 'catalog_load', resultData: { plan: {} } })} />);
    expect(screen.queryByTestId('crew-detail')).toBeNull();
    expect(screen.queryByText('Other tasks')).not.toBeInTheDocument();
  });

  it('catalog_load without plan -> CrewDetailCard with no execute', () => {
    render(<ChatMessage message={msg({ resultType: 'catalog_load', resultData: { plan: null } })} />);
    expect(screen.getByTestId('crew-detail')).toBeDisabled();
  });
  it('flow_list -> FlowListCard fires onCommand', () => {
    const onCommand = vi.fn();
    render(<ChatMessage message={msg({ resultType: 'flow_list', resultData: { flows: [] } })} onCommand={onCommand} />);
    fireEvent.click(screen.getByTestId('flow-list'));
    expect(onCommand).toHaveBeenCalled();
  });
  it('flow_load with flow -> FlowDetailCard fires onExecuteFlow', () => {
    const onExecuteFlow = vi.fn();
    render(
      <ChatMessage
        message={msg({ resultType: 'flow_load', resultData: { flow: { id: 'f', nodes: [], edges: [] } } })}
        onExecuteFlow={onExecuteFlow}
      />,
    );
    fireEvent.click(screen.getByTestId('flow-detail'));
    expect(onExecuteFlow).toHaveBeenCalled();
  });
  it('flow_load without flow -> FlowDetailCard disabled', () => {
    render(<ChatMessage message={msg({ resultType: 'flow_load', resultData: { flow: null } })} />);
    expect(screen.getByTestId('flow-detail')).toBeDisabled();
  });
});

describe('ChatMessage — execute and help routing', () => {
  it('execute_crew with plan -> CrewDetailCard fires onExecuteCrew', () => {
    const onExecuteCrew = vi.fn();
    render(
      <ChatMessage
        message={msg({ resultType: 'execute_crew', resultData: { plan: { id: 'p', nodes: [], edges: [] } } })}
        onExecuteCrew={onExecuteCrew}
      />,
    );
    fireEvent.click(screen.getByTestId('crew-detail'));
    expect(onExecuteCrew).toHaveBeenCalled();
  });
  it('execute_crew without plan -> renders nothing', () => {
    render(<ChatMessage message={msg({ resultType: 'execute_crew', resultData: {} })} />);
    expect(screen.queryByTestId('crew-detail')).not.toBeInTheDocument();
  });
  it('execute_flow with flow -> FlowDetailCard fires onExecuteFlow', () => {
    const onExecuteFlow = vi.fn();
    render(
      <ChatMessage
        message={msg({ resultType: 'execute_flow', resultData: { flow: { id: 'f', nodes: [], edges: [] } } })}
        onExecuteFlow={onExecuteFlow}
      />,
    );
    fireEvent.click(screen.getByTestId('flow-detail'));
    expect(onExecuteFlow).toHaveBeenCalled();
  });
  it('execute_flow without flow -> renders nothing', () => {
    render(<ChatMessage message={msg({ resultType: 'execute_flow', resultData: {} })} />);
    expect(screen.queryByTestId('flow-detail')).not.toBeInTheDocument();
  });
  it('help with message uses the message', () => {
    render(<ChatMessage message={msg({ resultType: 'help', resultData: { message: 'help text' } })} />);
    expect(screen.getByTestId('help-card')).toHaveTextContent('help text');
  });
  it('help without message falls back to content', () => {
    render(<ChatMessage message={msg({ content: 'fallback help', resultType: 'help', resultData: {} })} />);
    expect(screen.getByTestId('help-card')).toHaveTextContent('fallback help');
  });
  it('unknown resultType -> renders nothing rich', () => {
    render(<ChatMessage message={msg({ resultType: 'something_else', resultData: { x: 1 } })} />);
    expect(screen.getByTestId('content')).toBeInTheDocument();
  });
});

describe('ChatMessage — a2ui and missing-data routing', () => {
  it('a2ui -> renders the shared A2UI surface inline alongside the text', () => {
    render(
      <ChatMessage
        message={msg({
          content: 'Here is your deck.',
          resultType: 'a2ui',
          resultData: { surfaceKind: 'presentation', root: 'r', components: [], dataModel: {} },
        })}
      />,
    );
    // Both the prose AND the rendered surface show — inline-in-chat by default.
    expect(screen.getByTestId('content')).toHaveTextContent('Here is your deck.');
    expect(screen.getByTestId('a2ui-renderer')).toHaveTextContent('presentation');
  });
  it('resultType present but resultData missing -> no rich content', () => {
    render(<ChatMessage message={msg({ resultType: 'agent', resultData: undefined })} />);
    expect(screen.queryByTestId('agent-card')).not.toBeInTheDocument();
  });
});

describe('ChatMessage — trace messages', () => {
  it('renders a pending tool_call with a spinner (no detail)', () => {
    render(<ChatMessage message={msg({ resultType: 'trace', resultData: { label: 'tool', kind: 'tool_call' } })} />);
    expect(screen.getByText('tool')).toBeInTheDocument();
  });
  it('renders a tool_result with ms duration and an expandable detail', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'trace',
          resultData: { label: 'search', kind: 'tool_result', durationMs: 250, sublabel: 'query', detail: 'big output' },
        })}
      />,
    );
    expect(screen.getByText(/250ms/)).toBeInTheDocument();
    expect(screen.getByText('query')).toBeInTheDocument();
    // detail collapsed initially; click to expand then collapse
    fireEvent.click(screen.getByText('search').closest('button')!);
    expect(screen.getByText('big output')).toBeInTheDocument();
    fireEvent.click(screen.getByText('search').closest('button')!);
  });
  it('renders a Genie tool_result as a normal collapsed trace pill (no bespoke inline card)', () => {
    // Genie no longer has a special inline renderer — its answer flows through the
    // shared A2UI composer/surface like every other deliverable. The tool_result is
    // just the plumbing: a collapsed pill that expands to the raw detail on click.
    const genieDetail = [
      'Question:',
      'Top countries?',
      '',
      'Answer:',
      'Switzerland leads the customer base.',
    ].join('\n');
    render(
      <ChatMessage
        message={msg({
          resultType: 'trace',
          resultData: { label: 'GenieTool', kind: 'tool_result', durationMs: 4200, detail: genieDetail },
        })}
      />,
    );
    // Collapsed by default — the detail is hidden until the pill is expanded, and
    // there is no Genie-specific "Show question & SQL" inline affordance.
    expect(screen.queryByText(/Switzerland leads the customer base/)).not.toBeInTheDocument();
    expect(screen.queryByText('Show question & SQL')).not.toBeInTheDocument();
    // Expanding the GenieTool pill reveals the raw detail.
    fireEvent.click(screen.getByText('GenieTool').closest('button')!);
    expect(screen.getByText(/Switzerland leads the customer base/)).toBeInTheDocument();
  });
  it('renders an event with seconds duration and whitespace-only detail (not expandable)', () => {
    render(
      <ChatMessage
        message={msg({ resultType: 'trace', resultData: { label: 'evt', kind: 'event', durationMs: 1500, detail: '   ' } })}
      />,
    );
    expect(screen.getByText(/1\.50s/)).toBeInTheDocument();
    // not expandable -> clicking does nothing harmful
    fireEvent.click(screen.getByText('evt').closest('button')!);
    expect(screen.queryByText('   ')).not.toBeInTheDocument();
  });
});

describe('ChatMessage — a2ui preview-pane note', () => {
  // These tests drive the real executionStore preview state; reset it after each
  // so the inline-a2ui test elsewhere in this file keeps seeing a closed pane.
  afterEach(() => {
    useExecutionStore.setState({ previewPaneOpen: false, previewSourceMessageId: null });
  });

  const a2uiMsg = (id: string) =>
    msg({
      id,
      content: 'Here is your deck.',
      resultType: 'a2ui',
      resultData: { surfaceKind: 'presentation', root: 'r', components: [], dataModel: {} },
    });

  it('shows the "Opened in the side panel" note (not the inline surface) when the pane owns this message', () => {
    useExecutionStore.setState({ previewPaneOpen: true, previewSourceMessageId: 'm-side' });
    render(<ChatMessage message={a2uiMsg('m-side')} />);
    expect(screen.getByText('Opened in the side panel')).toBeInTheDocument();
    expect(screen.getByText('Show here')).toBeInTheDocument();
    // the inline surface is suppressed while it lives in the side pane
    expect(screen.queryByTestId('a2ui-renderer')).toBeNull();
  });

  it('still renders inline when the pane is open for a DIFFERENT message', () => {
    useExecutionStore.setState({ previewPaneOpen: true, previewSourceMessageId: 'other' });
    render(<ChatMessage message={a2uiMsg('m-mine')} />);
    expect(screen.getByTestId('a2ui-renderer')).toHaveTextContent('presentation');
    expect(screen.queryByText('Opened in the side panel')).toBeNull();
  });

  it('"Show here" closes the preview pane (clearPreview)', () => {
    useExecutionStore.setState({ previewPaneOpen: true, previewSourceMessageId: 'm-side' });
    render(<ChatMessage message={a2uiMsg('m-side')} />);
    fireEvent.click(screen.getByText('Show here'));
    expect(useExecutionStore.getState().previewPaneOpen).toBe(false);
  });

  it('the inline expand control opens the preview pane for this message', () => {
    const spy = vi.spyOn(useExecutionStore.getState(), 'openPreviewPane');
    render(<ChatMessage message={a2uiMsg('m-expand')} />);
    fireEvent.click(screen.getByLabelText('Open in preview pane'));
    expect(spy).toHaveBeenCalledWith(expect.anything(), 'm-expand');
    spy.mockRestore();
  });
});

describe('ChatMessage attached images', () => {
  it('shows a thumbnail for each image on the user message', async () => {
    const { AssetService } = await import('../../../../api/chat/AssetService');
    const spy = vi.spyOn(AssetService, 'dataUrl').mockResolvedValue('data:image/png;base64,QQ==');
    render(
      <ChatMessage
        message={{
          id: 'u1',
          role: 'user',
          content: 'use these',
          timestamp: new Date(),
          images: [
            { id: 'img-1', name: 'logo.png', width: 10, height: 10 },
            { id: 'img-2', name: 'chart.png' },
          ],
        } as never}
      />,
    );
    const strip = screen.getByTestId('message-images');
    expect(within(strip).getByRole('img', { name: 'Image logo.png' })).toBeInTheDocument();
    expect(within(strip).getByRole('img', { name: 'Image chart.png' })).toBeInTheDocument();
    spy.mockRestore();
  });
});
