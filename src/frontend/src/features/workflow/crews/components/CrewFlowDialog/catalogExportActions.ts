import type { Dispatch, MouseEvent as ReactMouseEvent, SetStateAction } from 'react';
import { AgentService } from '../../../../../api/workflow/AgentService';
import { CrewService } from '../../../../../api/workflow/CrewService';
import { FlowService } from '../../../../../api/workflow/FlowService';
import { TaskService } from '../../../../../api/workflow/TaskService';
import type { CrewResponse } from '../../../../../types/workflow/crew';
import type { FlowResponse } from '../../../../../types/workflow/flow';

type SetState<T> = Dispatch<SetStateAction<T>>;

/** Saves `data` as an indented JSON file through a temporary object-URL link. */
export function downloadJsonFile(filename: string, data: unknown): void {
  const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(url);
}

export async function exportFlowFile(event: ReactMouseEvent, flow: FlowResponse, setError: SetState<string | null>): Promise<void> {
  event.stopPropagation();
  try {
    downloadJsonFile(`flow_${flow.name.replace(/\s+/g, '_').toLowerCase()}.json`, flow);
  } catch (error) {
    console.error('Error exporting flow:', error);
    setError('Failed to export flow');
  }
}

export async function exportCrewFile(event: ReactMouseEvent, crew: CrewResponse, setError: SetState<string | null>): Promise<void> {
  event.stopPropagation();
  try {
    downloadJsonFile(`crew_${crew.name.replace(/\s+/g, '_').toLowerCase()}.json`, crew);
  } catch (error) {
    console.error('Error exporting crew:', error);
    setError('Failed to export crew');
  }
}

/** Dependencies the bulk export actions need from the dialog. */
export interface ExportActionDeps {
  setLoading: SetState<boolean>;
  setError: SetState<string | null>;
}

export async function exportAllFlows(deps: ExportActionDeps): Promise<void> {
  try {
    deps.setLoading(true);
    deps.setError(null);

    // Get all flows
    const allFlows = await FlowService.getFlows();

    // Package in a format for export
    downloadJsonFile(`all_flows_export_${new Date().toISOString().slice(0, 10)}.json`, {
      flows: allFlows,
      exportDate: new Date().toISOString()
    });
  } catch (error) {
    console.error('Error exporting all flows:', error);
    deps.setError('Failed to export all flows');
  } finally {
    deps.setLoading(false);
  }
}

export async function exportEverything(deps: ExportActionDeps): Promise<void> {
  try {
    deps.setLoading(true);
    deps.setError(null);

    // Get all data
    const allCrews = await CrewService.getCrews();
    const allFlows = await FlowService.getFlows();
    const allAgents = await AgentService.listAgents();
    const allTasks = await TaskService.listTasks();

    // Package in a format for export
    downloadJsonFile(`complete_export_${new Date().toISOString().slice(0, 10)}.json`, {
      crews: allCrews,
      flows: allFlows,
      agents: allAgents,
      tasks: allTasks,
      exportDate: new Date().toISOString()
    });
  } catch (error) {
    console.error('Error exporting all data:', error);
    deps.setError('Failed to export all data');
  } finally {
    deps.setLoading(false);
  }
}
