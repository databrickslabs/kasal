/**
 * Shared setup for the flowExecutionStore tests.
 */
import { useFlowExecutionStore } from './flowExecutionStore';

/** Reset the store to its initial state before each test. */
export function resetFlowExecutionStore(): void {
  useFlowExecutionStore.setState({
    currentJobId: null,
    crewNodeStates: new Map(),
    isExecuting: false,
    flowStatus: null,
    crewTaskCounts: new Map(),
    crewCompletedTasks: new Map(),
    crewFailed: new Set(),
  });
}
