import type { CrewExecutionState, CrewGet, CrewSet } from './types';

export const createTrifectaActions = (
  set: CrewSet,
  get: CrewGet,
): Pick<CrewExecutionState, 'setShowTrifectaDialog' | 'handleTrifectaProceed' | 'handleTrifectaCancel'> => ({
  // Trifecta warning dialog methods
  setShowTrifectaDialog: (show) => set({ showTrifectaDialog: show }),
  handleTrifectaProceed: () => {
    const { pendingTrifectaExecution } = get();
    set({ showTrifectaDialog: false, trifectaAcknowledged: true, pendingTrifectaExecution: null });
    if (pendingTrifectaExecution) {
      void get().handleRunClick(pendingTrifectaExecution.type);
    }
  },
  handleTrifectaCancel: () => {
    set({ showTrifectaDialog: false, trifectaAssessment: null, pendingTrifectaExecution: null, trifectaAcknowledged: false });
  },
});
