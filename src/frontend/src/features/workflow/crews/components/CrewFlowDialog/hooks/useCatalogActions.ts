import type { ChangeEvent, MouseEvent } from 'react';
import type { CrewResponse } from '../../../../../../types/workflow/crew';
import type { FlowResponse } from '../../../../../../types/workflow/flow';
import type { CrewFlowSelectionDialogProps } from '../../../../../../types/workflow/crewflowDialog';
import {
  deleteAgentItem, deleteAllAgents, deleteAllTasks, deleteCrewItem, deleteFlowItem, deleteTaskItem,
  type DeleteActionDeps,
} from '../catalogDeleteActions';
import { exportAllFlows, exportCrewFile, exportEverything, exportFlowFile, type ExportActionDeps } from '../catalogExportActions';
import { importBulkFile, importFlowFile, type ImportActionDeps } from '../catalogImportActions';
import { openCrewOnCanvas, openFlowOnCanvas, type OpenActionDeps } from '../catalogOpenActions';
import type { useCatalogLists } from './useCatalogLists';
import type { useCatalogRefs } from './useCatalogRefs';
import type { useCatalogSelection } from './useCatalogSelection';

export interface UseCatalogActionsOptions {
  lists: ReturnType<typeof useCatalogLists>;
  selection: ReturnType<typeof useCatalogSelection>;
  refs: ReturnType<typeof useCatalogRefs>;
  onClose: () => void;
  onCrewSelect: CrewFlowSelectionDialogProps['onCrewSelect'];
  onFlowSelect: CrewFlowSelectionDialogProps['onFlowSelect'];
}

/** Binds the catalog's item, import and export actions to the dialog's state. */
export function useCatalogActions({ lists, selection, refs, onClose, onCrewSelect, onFlowSelect }: UseCatalogActionsOptions) {
  const { setLoading, setError, setImportSuccess, loadAgents, loadTasks, loadCrews, loadFlows } = lists;
  const openDeps: OpenActionDeps = { onClose, onCrewSelect, onFlowSelect, setLoading, setError };
  const deleteDeps: DeleteActionDeps = {
    ...lists,
    setSelectedAgents: selection.setSelectedAgents,
    setSelectedTasks: selection.setSelectedTasks,
  };
  const importDeps: ImportActionDeps = { setLoading, setError, setImportSuccess, loadAgents, loadTasks, loadCrews, loadFlows };
  const exportDeps: ExportActionDeps = { setLoading, setError };
  return {
    handleCrewSelect: (crewId: string, asCopy = false) => openCrewOnCanvas(openDeps, crewId, asCopy),
    handleFlowSelect: (flowId: string) => openFlowOnCanvas(openDeps, flowId),
    handleEditFlow: (event: MouseEvent, flowId: string) => {
      event.stopPropagation();
      void openFlowOnCanvas(openDeps, flowId);
    },
    handleDeleteFlow: (event: MouseEvent, flowId: string) => deleteFlowItem(deleteDeps, event, flowId),
    handleDeleteCrew: (event: MouseEvent, crewId: string) => deleteCrewItem(deleteDeps, event, crewId),
    handleDeleteAgent: (event: MouseEvent, agentId: string) => deleteAgentItem(deleteDeps, event, agentId),
    handleDeleteTask: (event: MouseEvent, taskId: string) => deleteTaskItem(deleteDeps, event, taskId),
    handleDeleteAllAgents: () => deleteAllAgents(deleteDeps),
    handleDeleteAllTasks: () => deleteAllTasks(deleteDeps),
    handleExportFlow: (event: MouseEvent, flow: FlowResponse) => exportFlowFile(event, flow, setError),
    handleExportCrew: (event: MouseEvent, crew: CrewResponse) => exportCrewFile(event, crew, setError),
    handleExportAllFlows: () => exportAllFlows(exportDeps),
    handleExportEverything: () => exportEverything(exportDeps),
    handleImportFlow: (event: ChangeEvent<HTMLInputElement>) => importFlowFile(event, importDeps),
    handleBulkImport: (event: ChangeEvent<HTMLInputElement>) => importBulkFile(event, importDeps),
    handleImportFlowClick: () => refs.flowFileInput.current?.click(),
    handleBulkImportClick: () => refs.bulkFileInput.current?.click(),
  };
}
