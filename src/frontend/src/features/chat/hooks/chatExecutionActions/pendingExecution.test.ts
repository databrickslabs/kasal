import { describe, expect, it, vi } from 'vitest';
import { resumePendingExecution } from './pendingExecution';
import { generatedToolConfigs } from './runConfigs';
import type { RunLaunchers } from './types';

function launchers(): RunLaunchers {
  return {
    doExecuteCrew: vi.fn(async () => undefined),
    doExecuteGenerated: vi.fn(async () => undefined),
    doExecuteFlow: vi.fn(async () => undefined),
  };
}

describe('resuming a parked run', () => {
  it('a crew run keeps what the router bound, and the card wins a collision', () => {
    const run = launchers();
    resumePendingExecution(
      { type: 'crew', plan: { name: 'C', nodes: [], edges: [] }, boundInputs: { region: 'DACH', quarter: 'Q1' },
        request: 'review Q1', referencedAnswer: 'earlier' },
      { quarter: 'Q2' }, run, vi.fn());
    expect(run.doExecuteCrew).toHaveBeenCalledWith(
      { name: 'C', nodes: [], edges: [] }, { region: 'DACH', quarter: 'Q2' }, 'review Q1', 'earlier');
  });

  it('a flow run carries its routed capability', () => {
    const run = launchers();
    const flow = { name: 'F', nodes: [], edges: [] };
    resumePendingExecution({ type: 'flow', flow, capability: 'cap', request: 'go' }, { a: '1' }, run, vi.fn());
    expect(run.doExecuteFlow).toHaveBeenCalledWith(flow, { a: '1' }, 'go', 'cap');
  });

  it('a generated run resumes in the session that generated it', () => {
    const run = launchers();
    const data = { agents: [], tasks: [] };
    resumePendingExecution({ type: 'generated', data, spaceId: 'sp', originSession: 's0' }, { a: '1' }, run, vi.fn());
    expect(run.doExecuteGenerated).toHaveBeenCalledWith(data, 'sp', { a: '1' }, { originSession: 's0' });
  });

  it('a prompt that outlived its run asks for a re-run', () => {
    const run = launchers();
    const addMessage = vi.fn((..._a: unknown[]) => 'mid');
    resumePendingExecution(null, { a: '1' }, run, addMessage);
    expect(addMessage).toHaveBeenCalledWith(
      'assistant', 'This run prompt has expired — start the run again to use these variables.');
    expect(run.doExecuteCrew).not.toHaveBeenCalled();
  });
});

describe('generatedToolConfigs', () => {
  it('configures Genie and Agent Bricks by tool name, and nothing when neither is picked', () => {
    expect(generatedToolConfigs(undefined, [])).toBeUndefined();
    expect(generatedToolConfigs('space-1', ['ep'])).toEqual({
      GenieTool: { spaceId: 'space-1' },
      AgentBricksTool: { endpointName: ['ep'] },
    });
  });
});
