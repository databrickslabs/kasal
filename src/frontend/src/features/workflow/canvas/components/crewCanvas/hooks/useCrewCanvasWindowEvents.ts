import { useEffect } from 'react';
import { EdgeChange } from 'reactflow';
import type { SetDialogOpen } from './useCrewCanvasDialogState';

/**
 * Window events other parts of the workspace use to drive the crew canvas:
 * fit view, open the generation dialogs, delete an edge.
 */
export const useCrewCanvasWindowEvents = (
  onEdgesChange: (changes: EdgeChange[]) => void,
  setDialogOpen: SetDialogOpen,
) => {
  useEffect(() => {
    const fitViewToNodes = () => {
      // Dispatch the internal event that triggers UI-aware fit view
      window.dispatchEvent(new Event('fitViewToNodesInternal'));
    };
    const openAgentGenerationDialog = () => setDialogOpen('agentGeneration', true);
    const openTaskGenerationDialog = () => setDialogOpen('taskGeneration', true);
    const handleEdgeDelete = (event: CustomEvent) => {
      const { id } = event.detail;
      onEdgesChange([{ type: 'remove', id }]);
    };

    const listeners: Array<[string, EventListener]> = [
      ['fitViewToNodes', fitViewToNodes],
      ['openAgentGenerationDialog', openAgentGenerationDialog],
      ['openTaskGenerationDialog', openTaskGenerationDialog],
      ['edge:delete', handleEdgeDelete as EventListener],
    ];
    listeners.forEach(([name, listener]) => window.addEventListener(name, listener));
    return () => {
      listeners.forEach(([name, listener]) => window.removeEventListener(name, listener));
    };
  }, [onEdgesChange, setDialogOpen]);
};
