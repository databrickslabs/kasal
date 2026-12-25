import { describe, it, expect, beforeEach } from 'vitest';
import { useFlowWizardStore } from './flowWizard';
import type { Action } from '../types/workflow/flow';

const action = (id: string, taskId: string): Action => ({
  id,
  crewId: 'crew-1',
  crewName: 'Crew',
  taskId,
  taskName: `Task ${taskId}`,
});

describe('flowWizard handleDeleteAction', () => {
  beforeEach(() => {
    useFlowWizardStore.setState({ actions: [] });
  });

  it('removes only the actions that belong to the deleted task', () => {
    const keep = action('a-keep', 'task-keep');
    const drop = action('a-drop', 'task-drop');
    useFlowWizardStore.setState({ actions: [keep, drop] });

    useFlowWizardStore.getState().handleDeleteAction('task-drop');

    expect(useFlowWizardStore.getState().actions).toEqual([keep]);
  });

  it('leaves the actions alone when no action belongs to the task', () => {
    const keep = action('a-keep', 'task-keep');
    useFlowWizardStore.setState({ actions: [keep] });

    useFlowWizardStore.getState().handleDeleteAction('missing');

    expect(useFlowWizardStore.getState().actions).toEqual([keep]);
  });
});
