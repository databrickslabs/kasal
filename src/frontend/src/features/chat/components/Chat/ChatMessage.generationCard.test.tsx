/**
 * ChatMessage tests for the generated-crew card: generation_complete grouping
 * and normalization, the save-to-catalog bookmark and the Genie run button.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import { CrewNameConflictError } from '../../api/crews';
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

const genMsg = () =>
  msg({
    resultType: 'generation_complete',
    resultData: { agents: [{ id: 'a1', name: 'A' }], tasks: [{ id: 't1', name: 'T' }] },
  });

describe('ChatMessage — generation_complete grouping', () => {
  it('groups each task under its assigned agent with a per-agent task count', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: {
            agents: [
              { name: 'Researcher', role: 'Senior Researcher', goal: 'find', backstory: 'bg', tools: ['t1'] },
              { name: 'Writer' },
            ],
            tasks: [
              { name: 'Gather', assigned_agent: 'Researcher', description: 'desc', expected_output: 'out', tools: ['t2'] },
              { name: 'Review', assigned_agent: 'Researcher' },
              { name: 'Draft', assigned_agent: 'Writer' },
            ],
          },
        })}
      />,
    );
    // Combined summary, per-agent task badges (Researcher: 2, Writer: 1)
    expect(screen.getByText('2 Agents · 3 Tasks')).toBeInTheDocument();
    expect(screen.getByText('2 tasks')).toBeInTheDocument();
    expect(screen.getByText('1 task')).toBeInTheDocument();
    // role shown as a subtitle only when it differs from the name
    expect(screen.getByText('Senior Researcher')).toBeInTheDocument();
    // expand the agent + a nested task
    fireEvent.click(screen.getByText('Researcher').closest('button')!);
    expect(screen.getByText(/find/)).toBeInTheDocument();
    expect(screen.getByText(/bg/)).toBeInTheDocument();
    fireEvent.click(screen.getByText('Gather').closest('button')!);
    expect(screen.getByText('desc')).toBeInTheDocument();
    expect(screen.getByText('out')).toBeInTheDocument();
    // all tasks nested under their agent — no orphan section
    expect(screen.getByText('Review')).toBeInTheDocument();
    expect(screen.getByText('Draft')).toBeInTheDocument();
    expect(screen.queryByText('Other tasks')).not.toBeInTheDocument();
  });

  it('pluralizes the summary, uses index fallbacks, and lists agent-less tasks under "Other tasks"', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: { agents: [{}, {}], tasks: [{}, {}] },
        })}
      />,
    );
    expect(screen.getByText('2 Agents · 2 Tasks')).toBeInTheDocument();
    expect(screen.getByText('Agent 1')).toBeInTheDocument();
    expect(screen.getByText('Task 1')).toBeInTheDocument();
    // unassigned tasks grouped separately (agents present → "Other tasks")
    expect(screen.getByText('Other tasks')).toBeInTheDocument();
  });
});

describe('ChatMessage — generation_complete task matching', () => {
  it('matches a task to its agent by agent_id or the "agent" field', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: {
            agents: [{ name: 'Alpha', id: 'a1', role: 'Alpha' }, { name: 'Beta' }],
            tasks: [{ name: 'ById', agent_id: 'a1' }, { name: 'ByAgentField', agent: 'Beta' }],
          },
        })}
      />,
    );
    expect(screen.getByText('ById')).toBeInTheDocument();
    expect(screen.getByText('ByAgentField')).toBeInTheDocument();
    expect(screen.queryByText('Other tasks')).not.toBeInTheDocument();
    // each agent resolves exactly one task
    expect(screen.getAllByText('1 task')).toHaveLength(2);
  });

  it('labels a tasks-only crew (no agents) with the task count — singular and plural', () => {
    const { unmount } = render(
      <ChatMessage
        message={msg({ resultType: 'generation_complete', resultData: { agents: [], tasks: [{ name: 'Solo' }] } })}
      />,
    );
    // no agents → orphan-section header uses the count, not "Other tasks"
    // (both the top summary and the orphan header render the singular label)
    expect(screen.getAllByText('1 Task').length).toBeGreaterThanOrEqual(2);
    expect(screen.queryByText('Other tasks')).not.toBeInTheDocument();
    unmount();

    render(
      <ChatMessage
        message={msg({ resultType: 'generation_complete', resultData: { agents: [], tasks: [{ name: 'One' }, { name: 'Two' }] } })}
      />,
    );
    expect(screen.getAllByText('2 Tasks').length).toBeGreaterThanOrEqual(2);
  });
});

describe('ChatMessage — generation_complete Genie selector', () => {
  it('shows the Genie selector when an agent uses GenieTool (resolved via toolNameMap)', () => {
    appState.toolNameMap = { '5': 'GenieTool' };
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: { agents: [{ name: 'A', tools: ['5'] }], tasks: [] },
        })}
        onExecuteGenerated={vi.fn()}
      />,
    );
    expect(screen.getByTestId('genie-selector')).toBeInTheDocument();
  });

  it('shows the Genie selector when a task uses GenieTool directly', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: { agents: [], tasks: [{ name: 'T', tools: ['GenieTool'] }] },
        })}
        onExecuteGenerated={vi.fn()}
      />,
    );
    expect(screen.getByTestId('genie-selector')).toBeInTheDocument();
  });
});

describe('ChatMessage — generation_complete normalization', () => {
  it('normalizes generation data nested under result/data/generation_result', () => {
    const { rerender } = render(
      <ChatMessage message={msg({ resultType: 'generation_complete', resultData: { result: { agents: [{ name: 'X' }], tasks: [] } } })} />,
    );
    expect(screen.getByText('X')).toBeInTheDocument();
    rerender(<ChatMessage message={msg({ resultType: 'generation_complete', resultData: { data: { agents: [{ name: 'Y' }], tasks: [] } } })} />);
    expect(screen.getByText('Y')).toBeInTheDocument();
    rerender(<ChatMessage message={msg({ resultType: 'generation_complete', resultData: { generation_result: { agents: [{ name: 'Z' }], tasks: [] } } })} />);
    expect(screen.getByText('Z')).toBeInTheDocument();
  });

  it('handles empty/invalid generation data (no agents, no tasks)', () => {
    render(<ChatMessage message={msg({ resultType: 'generation_complete', resultData: null })} />);
    expect(screen.queryByText(/Agent/)).not.toBeInTheDocument();
    expect(screen.queryByTestId('genie-selector')).not.toBeInTheDocument();
  });

  it('handles truthy non-object generation data via normalizeGenerationData guard', () => {
    render(<ChatMessage message={msg({ resultType: 'generation_complete', resultData: 'not-an-object' as unknown as object })} />);
    expect(screen.queryByText(/Agent/)).not.toBeInTheDocument();
  });

  it('renders a role badge when the agent role differs from its name', () => {
    render(
      <ChatMessage
        message={msg({
          resultType: 'generation_complete',
          resultData: { agents: [{ name: 'Alice', role: 'Senior Researcher', goal: 'g' }], tasks: [] },
        })}
      />,
    );
    expect(screen.getByText('Alice')).toBeInTheDocument();
    expect(screen.getByText('Senior Researcher')).toBeInTheDocument();
  });

  it('does not expand rows that have no details', () => {
    render(
      <ChatMessage
        message={msg({ resultType: 'generation_complete', resultData: { agents: [{ name: 'NoDetail' }], tasks: [{ name: 'NoTaskDetail' }] } })}
      />,
    );
    // buttons are disabled (no details) — clicking does nothing
    const agentBtn = screen.getByText('NoDetail').closest('button')!;
    expect(agentBtn).toBeDisabled();
  });
});

describe('ChatMessage — save crew bookmark', () => {
  it('does not render the bookmark when onSaveCrew is not provided', () => {
    render(<ChatMessage message={genMsg()} />);
    expect(screen.queryByLabelText(/save crew to catalog/i)).not.toBeInTheDocument();
  });

  it('does not render the bookmark when there are no agents or tasks', () => {
    render(
      <ChatMessage
        message={msg({ resultType: 'generation_complete', resultData: { agents: [], tasks: [] } })}
        onSaveCrew={vi.fn()}
      />,
    );
    expect(screen.queryByLabelText(/save crew to catalog/i)).not.toBeInTheDocument();
  });

  it('saves on click and shows the saved confirmation, then ignores further clicks', async () => {
    const onSaveCrew = vi.fn().mockResolvedValue({ id: 'c1', name: 'My Crew' });
    render(<ChatMessage message={genMsg()} onSaveCrew={onSaveCrew} />);
    const btn = screen.getByLabelText('Save crew to catalog');
    fireEvent.click(btn);
    expect(await screen.findByText(/Saved .*My Crew.* to catalog/)).toBeInTheDocument();
    expect(onSaveCrew).toHaveBeenCalledTimes(1);
    // now disabled / labelled "Saved" — clicking again is a no-op
    const savedBtn = screen.getByLabelText('Saved to catalog');
    expect(savedBtn).toBeDisabled();
    fireEvent.click(savedBtn);
    expect(onSaveCrew).toHaveBeenCalledTimes(1);
  });

  it('ignores a second click while a save is in flight', async () => {
    let resolveSave: (v: { id: string; name: string }) => void = () => {};
    const onSaveCrew = vi.fn(
      () => new Promise<{ id: string; name: string }>((res) => { resolveSave = res; }),
    );
    render(<ChatMessage message={genMsg()} onSaveCrew={onSaveCrew} />);
    const btn = screen.getByLabelText('Save crew to catalog');
    fireEvent.click(btn); // starts saving (button now shows a spinner)
    fireEvent.click(btn); // in-flight → guard ignores it
    resolveSave({ id: 'c1', name: 'Done' });
    expect(await screen.findByText(/Saved .*Done.* to catalog/)).toBeInTheDocument();
    expect(onSaveCrew).toHaveBeenCalledTimes(1);
  });
});

describe('ChatMessage — save crew bookmark failures', () => {
  it('shows an error hint when saving fails', async () => {
    const onSaveCrew = vi.fn().mockRejectedValue(new Error('boom'));
    render(<ChatMessage message={genMsg()} onSaveCrew={onSaveCrew} />);
    fireEvent.click(screen.getByLabelText('Save crew to catalog'));
    expect(await screen.findByText(/Couldn.t save/i)).toBeInTheDocument();
    // still re-clickable after an error
    expect(screen.getByLabelText('Save crew to catalog')).not.toBeDisabled();
  });

  it('offers Overwrite when the name already exists, then retries with { overwrite: true }', async () => {
    const onSaveCrew = vi
      .fn()
      .mockRejectedValueOnce(new CrewNameConflictError('My Crew'))
      .mockResolvedValueOnce({ id: 'c1', name: 'My Crew' });
    render(<ChatMessage message={genMsg()} onSaveCrew={onSaveCrew} />);
    fireEvent.click(screen.getByLabelText('Save crew to catalog'));

    // conflict → "Already in catalog" hint + an Overwrite affordance
    expect(await screen.findByText(/Already in catalog/i)).toBeInTheDocument();
    const overwriteBtn = screen.getByText('Overwrite');
    expect(onSaveCrew).toHaveBeenNthCalledWith(1, expect.anything(), expect.not.objectContaining({ overwrite: true }));

    // clicking Overwrite re-saves, this time forcing overwrite
    fireEvent.click(overwriteBtn);
    expect(await screen.findByText(/Saved .*My Crew.* to catalog/)).toBeInTheDocument();
    expect(onSaveCrew).toHaveBeenCalledTimes(2);
    expect(onSaveCrew).toHaveBeenNthCalledWith(2, expect.anything(), expect.objectContaining({ overwrite: true }));
  });

  it('falls into the error state (not "exists") for a non-conflict rejection', async () => {
    const onSaveCrew = vi.fn().mockRejectedValue(new Error('boom'));
    render(<ChatMessage message={genMsg()} onSaveCrew={onSaveCrew} />);
    fireEvent.click(screen.getByLabelText('Save crew to catalog'));
    expect(await screen.findByText(/Couldn.t save/i)).toBeInTheDocument();
    expect(screen.queryByText(/Already in catalog/i)).not.toBeInTheDocument();
    expect(screen.queryByText('Overwrite')).not.toBeInTheDocument();
  });
});

describe('ChatMessage — save crew bookmark Genie space', () => {
  it('carries the selected Genie space into the save payload', async () => {
    const onSaveCrew = vi.fn().mockResolvedValue({ id: 'c1', name: 'Genie Crew' });
    render(
      <ChatMessage
        message={msg({
          // Unique id: genieSelectionStore is module-level + keyed by message id,
          // so a shared id would leak this picked space into sibling tests.
          id: 'genie-save-msg',
          resultType: 'generation_complete',
          resultData: { agents: [{ id: 'a1', name: 'A', tools: ['GenieTool'] }], tasks: [] },
        })}
        onSaveCrew={onSaveCrew}
        onExecuteGenerated={vi.fn()}
      />,
    );
    // Pick a Genie space, then save → the picked space rides along in the payload.
    fireEvent.click(screen.getByTestId('genie-pick'));
    fireEvent.click(screen.getByLabelText('Save crew to catalog'));
    expect(await screen.findByText(/Saved .*Genie Crew.* to catalog/)).toBeInTheDocument();
    expect(onSaveCrew).toHaveBeenCalledWith(expect.anything(), expect.objectContaining({ spaceId: 'space-123' }));
  });
});

describe('ChatMessage — Genie crew run button', () => {
  const genieMsg = () =>
    msg({
      resultType: 'generation_complete',
      resultData: { agents: [{ id: 'a1', name: 'A', tools: ['GenieTool'] }], tasks: [] },
    });

  it('shows the Run button (disabled) until a Genie space is selected, then runs with the space id', () => {
    const onExecuteGenerated = vi.fn();
    render(<ChatMessage message={genieMsg()} onExecuteGenerated={onExecuteGenerated} />);
    const runBtn = screen.getByText(/Select a Genie space to run/).closest('button')!;
    expect(runBtn).toBeDisabled();
    // clicking while disabled / no space does nothing
    fireEvent.click(runBtn);
    expect(onExecuteGenerated).not.toHaveBeenCalled();
    // pick a space via the selector's onChange — open it and choose
    // (GenieSpaceSelector is mocked to expose its value; drive onChange directly)
    fireEvent.click(screen.getByTestId('genie-pick'));
    const runBtn2 = screen.getByText('Run crew').closest('button')!;
    expect(runBtn2).not.toBeDisabled();
    fireEvent.click(runBtn2);
    expect(onExecuteGenerated).toHaveBeenCalledWith(expect.anything(), 'space-123');
    // becomes "Running…" and ignores a second click
    expect(screen.getByText('Running…')).toBeInTheDocument();
    fireEvent.click(screen.getByText('Running…').closest('button')!);
    expect(onExecuteGenerated).toHaveBeenCalledTimes(1);
  });

  it('does not render the Run button when onExecute is not provided', () => {
    render(<ChatMessage message={genieMsg()} />);
    expect(screen.queryByText(/Run crew|Select a Genie space/)).not.toBeInTheDocument();
  });
});
