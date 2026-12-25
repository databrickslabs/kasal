import type { Dispatch, MouseEvent, SetStateAction } from 'react';
import { AgentService } from '../../../../../api/workflow/AgentService';
import { CrewService } from '../../../../../api/workflow/CrewService';
import { FlowService } from '../../../../../api/workflow/FlowService';
import { TaskService } from '../../../../../api/workflow/TaskService';
import type { Agent } from '../../../../../types/workflow/agent';
import type { CrewResponse } from '../../../../../types/workflow/crew';
import type { FlowResponse } from '../../../../../types/workflow/flow';
import type { Task } from '../../../../../types/workflow/task';

type SetState<T> = Dispatch<SetStateAction<T>>;

/** Dependencies the delete actions need from the dialog. */
export interface DeleteActionDeps {
  agents: Agent[];
  tasks: Task[];
  setLoading: SetState<boolean>;
  setError: SetState<string | null>;
  setCrews: SetState<CrewResponse[]>;
  setFlows: SetState<FlowResponse[]>;
  setAgents: SetState<Agent[]>;
  setTasks: SetState<Task[]>;
  setSelectedAgents: SetState<Agent[]>;
  setSelectedTasks: SetState<Task[]>;
  loadCrews: () => Promise<void>;
  loadFlows: () => Promise<void>;
  loadAgents: () => Promise<void>;
  loadTasks: () => Promise<void>;
}

// Deleting removes the row from local state rather than calling load*().
//
// The reload was the whole problem: load* sets `loading`, and every TabPanel
// swaps its list for a centred spinner while it is true — so deleting one crew
// blanked the entire panel and rebuilt it, losing scroll position and reading
// as a full-screen refresh. The server is already the source of truth for the
// delete; re-fetching a list we can update in place buys nothing.
export async function deleteFlowItem(deps: DeleteActionDeps, event: MouseEvent, flowId: string): Promise<void> {
  event.stopPropagation();
  try {
    await FlowService.deleteFlow(flowId);
    deps.setFlows((current) => current.filter((flow) => String(flow.id) !== String(flowId)));
    deps.setError(null);
  } catch (error) {
    console.error('Error deleting flow:', error);
    deps.setError('Failed to delete flow');
    // The delete failed, so the row is still there on the server — put the
    // list back rather than leaving the UI disagreeing with it.
    deps.loadFlows();
  }
}

export async function deleteCrewItem(deps: DeleteActionDeps, event: MouseEvent, crewId: string): Promise<void> {
  event.stopPropagation();
  try {
    await CrewService.deleteCrew(crewId);
    deps.setCrews((current) => current.filter((crew) => String(crew.id) !== String(crewId)));
    deps.setError(null);
  } catch (error) {
    console.error('Error deleting crew:', error);
    deps.setError('Failed to delete crew');
    deps.loadCrews();
  }
}

export async function deleteAgentItem(deps: DeleteActionDeps, event: MouseEvent, agentId: string): Promise<void> {
  event.stopPropagation();
  try {
    deps.setLoading(true);
    const success = await AgentService.deleteAgent(agentId);
    if (success) {
      await deps.loadAgents();
      // Remove from selected if it was selected
      deps.setSelectedAgents(prev => prev.filter(a => a.id !== agentId));
    }
  } catch (error) {
    console.error('Error deleting agent:', error);
    deps.setError('Failed to delete agent');
  } finally {
    deps.setLoading(false);
  }
}

export async function deleteTaskItem(deps: DeleteActionDeps, event: MouseEvent, taskId: string): Promise<void> {
  event.stopPropagation();
  try {
    deps.setLoading(true);
    await TaskService.deleteTask(taskId);
    await deps.loadTasks();
    // Remove from selected if it was selected
    deps.setSelectedTasks(prev => prev.filter(t => t.id !== taskId));
  } catch (error) {
    console.error('Error deleting task:', error);
    deps.setError('Failed to delete task');
  } finally {
    deps.setLoading(false);
  }
}

export async function deleteAllAgents(deps: DeleteActionDeps): Promise<void> {
  if (!window.confirm('Are you sure you want to delete ALL agents? This action cannot be undone.')) {
    return;
  }

  try {
    deps.setLoading(true);
    deps.setError(null);

    // Delete all agents
    for (const agent of deps.agents) {
      if (agent.id) {
        await AgentService.deleteAgent(agent.id);
      }
    }

    // Clear the lists
    deps.setAgents([]);
    deps.setSelectedAgents([]);

    // Reload to ensure consistency
    await deps.loadAgents();
  } catch (err) {
    deps.setError('Failed to delete all agents');
    console.error('Error deleting all agents:', err);
    // Refresh to show current state
    await deps.loadAgents();
  } finally {
    deps.setLoading(false);
  }
}

export async function deleteAllTasks(deps: DeleteActionDeps): Promise<void> {
  if (!window.confirm('Are you sure you want to delete ALL tasks? This action cannot be undone.')) {
    return;
  }

  try {
    deps.setLoading(true);
    deps.setError(null);

    // Delete all tasks
    for (const task of deps.tasks) {
      if (task.id) {
        await TaskService.deleteTask(task.id);
      }
    }

    // Clear the lists
    deps.setTasks([]);
    deps.setSelectedTasks([]);

    // Reload to ensure consistency
    await deps.loadTasks();
  } catch (err) {
    deps.setError('Failed to delete all tasks');
    console.error('Error deleting all tasks:', err);
    // Refresh to show current state
    await deps.loadTasks();
  } finally {
    deps.setLoading(false);
  }
}
