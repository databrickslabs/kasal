import { activeSavedFlowId, runGuarded } from './executionHelpers';
import { oneStartAtATime } from './oneStartAtATime';
import type { CrewExecutionState, CrewGet, CrewSet } from './types';

/** Runs the pending execution the input dialog was opened for, with the collected values. */
export const createExecuteWithVariables = (set: CrewSet, get: CrewGet): CrewExecutionState['executeWithVariables'] =>
  oneStartAtATime(starting => set({ isStartingRun: starting }), async (variables: Record<string, string>) => {
    const state = get();
    // Run exactly what the dialog was opened for (handleRunClick is its only
    // opener). Nothing pending means that run already started: start nothing.
    const pending = state.pendingVariableExecution;
    if (!pending) return;
    const { nodes, edges } = pending;
    await runGuarded(
      set,
      () => (pending.type === 'crew'
        ? state.executeCrew(nodes, edges)
        : state.executeFlow(nodes, edges, activeSavedFlowId())),
      {
        inputVariables: variables,
        showInputVariablesDialog: false,
        pendingVariableExecution: null,
      },
    );
  });
