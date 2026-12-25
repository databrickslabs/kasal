import { useBuilderCanvasStore } from '../../app/sessions/builderCanvasStore';
import type { CrewExecutionState, CrewSet } from './types';

/** The canvas tab that is open now, or undefined. */
export const activeCanvasTab = () => {
  const canvasState = useBuilderCanvasStore.getState();
  return canvasState.canvases.find(tab => tab.id === canvasState.activeCanvasId);
};

/** The active tab's saved flow id, or undefined when it has none. */
export const activeSavedFlowId = (): string | undefined => activeCanvasTab()?.savedFlowId || undefined;

/**
 * The message shown for a failed start. A 409 means another job is running; its
 * "409: " prefix is dropped so the user reads the reason, not the status code.
 */
export const describeExecutionError = (error: unknown, fallback: string): string => {
  if (!(error instanceof Error)) return fallback;
  if (error.message.includes('409:') || error.message.includes('another job is currently running')) {
    return error.message.replace('409: ', '');
  }
  return error.message;
};

type ReasoningSettings = Pick<CrewExecutionState, 'reasoningEnabled' | 'reasoningLLM' | 'reasoningConfig'>;

/** Adds the reasoning model and budget to a run's inputs, when reasoning is on. */
export const addReasoningInputs = (inputs: Record<string, unknown>, settings: ReasoningSettings): void => {
  if (settings.reasoningEnabled && settings.reasoningLLM) {
    inputs.reasoning_llm = settings.reasoningLLM;
  }
  if (settings.reasoningEnabled) {
    inputs.reasoning_config = settings.reasoningConfig;
  }
};

/** Adds the manager model for a hierarchical run that has one. */
export const addManagerLLMInput = (
  inputs: Record<string, unknown>,
  processType: CrewExecutionState['processType'],
  managerLLM: string,
): void => {
  if (processType === 'hierarchical' && managerLLM) {
    inputs.manager_llm = managerLLM;
  }
};

/**
 * Runs one guarded execution: marks the store executing, applies any extra
 * state patch in the same update, and turns a thrown error into the error dialog.
 */
export const runGuarded = async (
  set: CrewSet,
  run: () => Promise<unknown>,
  patch: Partial<CrewExecutionState> = {},
): Promise<void> => {
  set({ ...patch, isExecuting: true });
  try {
    await run();
  } catch (error) {
    set({
      errorMessage: error instanceof Error ? error.message : 'Failed to execute',
      showError: true
    });
  } finally {
    set({ isExecuting: false });
  }
};
