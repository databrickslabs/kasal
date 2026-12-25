import { useEffect, useState } from 'react';
import type { Dispatch, SetStateAction } from 'react';
import { AgentService } from '../../../../../../api/workflow/AgentService';
import { CrewFeedbackService, CrewService } from '../../../../../../api/workflow/CrewService';
import { FlowService } from '../../../../../../api/workflow/FlowService';
import { TaskService } from '../../../../../../api/workflow/TaskService';
import { usePublicationStore } from '../../../../../../store/publication';
import type { Agent } from '../../../../../../types/workflow/agent';
import type { CrewResponse } from '../../../../../../types/workflow/crew';
import type { FlowResponse } from '../../../../../../types/workflow/flow';
import type { Task } from '../../../../../../types/workflow/task';
import type { FeedbackCount } from './useCatalogFeedback';

type SetState<T> = Dispatch<SetStateAction<T>>;

/** Runs a list fetch, tracking loading and the error banner the same way for every list. */
async function loadCatalogItems<T>(
  label: string,
  fetchItems: () => Promise<T>,
  apply: (items: T) => void,
  setLoading: SetState<boolean>,
  setError: SetState<string | null>,
): Promise<void> {
  setLoading(true);
  try {
    apply(await fetchItems());
    setError(null);
  } catch (error) {
    console.error(`Error loading ${label}:`, error);
    setError(`Failed to load ${label}`);
  } finally {
    setLoading(false);
  }
}

/** Best-effort: feedback counts for the catalog cards. */
function refreshFeedbackSummary(setFeedbackSummary: SetState<Record<string, FeedbackCount>>): void {
  CrewFeedbackService.getSummary()
    .then((rows) => {
      const map: Record<string, FeedbackCount> = {};
      for (const r of rows) map[r.crew_id] = { up: r.up, down: r.down };
      setFeedbackSummary(map);
    })
    .catch(() => undefined);
}

export interface UseCatalogListsOptions {
  open: boolean;
  tabValue: number;
  kasalFlowEnabled: boolean;
  setFeedbackSummary: SetState<Record<string, FeedbackCount>>;
}

/** The four catalog lists, their loaders, and the load-on-tab effect. */
export function useCatalogLists({ open, tabValue, kasalFlowEnabled, setFeedbackSummary }: UseCatalogListsOptions) {
  const [crews, setCrews] = useState<CrewResponse[]>([]);
  const [flows, setFlows] = useState<FlowResponse[]>([]);
  const [agents, setAgents] = useState<Agent[]>([]);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [importSuccess, setImportSuccess] = useState<string | null>(null);
  const refreshPublications = usePublicationStore((s) => s.refresh);

  const loadCrews = () => loadCatalogItems('crews', () => CrewService.getCrews(), (fetched) => {
    setCrews(fetched);
    refreshFeedbackSummary(setFeedbackSummary);
  }, setLoading, setError);
  const loadFlows = () => loadCatalogItems('flows', () => FlowService.getFlows(), setFlows, setLoading, setError);
  const loadAgents = () => loadCatalogItems('agents', () => AgentService.listAgents(), setAgents, setLoading, setError);
  const loadTasks = () => loadCatalogItems('tasks', () => TaskService.listTasks(), setTasks, setLoading, setError);

  useEffect(() => {
    if (open) {
      // Load data based on current tab
      if (tabValue === 0) {
        loadCrews();
        refreshPublications();
      } else if (tabValue === 1) {
        loadAgents();
      } else if (tabValue === 2) {
        loadTasks();
      } else if (tabValue === 3 && kasalFlowEnabled) {
        loadFlows();
        refreshPublications();
      }
    }
  }, [open, tabValue, kasalFlowEnabled]);

  return {
    crews, setCrews, flows, setFlows, agents, setAgents, tasks, setTasks,
    loading, setLoading, error, setError, importSuccess, setImportSuccess,
    loadCrews, loadFlows, loadAgents, loadTasks,
  };
}
