import { useEffect, useState } from 'react';
import type { Agent } from '../../../../../../types/workflow/agent';
import type { Task } from '../../../../../../types/workflow/task';

/** Adds `item` to the selection, or removes it when a matching entry is already there. */
function toggleItem<T>(items: T[], item: T, matches: (other: T) => boolean): T[] {
  return items.some(matches) ? items.filter((other) => !matches(other)) : [...items, item];
}

export interface UseCatalogSelectionOptions {
  open: boolean;
  agents: Agent[];
  tasks: Task[];
  onAgentSelect?: (agents: Agent[]) => void;
  onTaskSelect?: (tasks: Task[]) => void;
  onClose: () => void;
}

/** Agents and tasks picked in the dialog, to be placed on the canvas. */
export function useCatalogSelection({ open, agents, tasks, onAgentSelect, onTaskSelect, onClose }: UseCatalogSelectionOptions) {
  const [selectedAgents, setSelectedAgents] = useState<Agent[]>([]);
  const [selectedTasks, setSelectedTasks] = useState<Task[]>([]);

  // Clear selections when closing dialog
  useEffect(() => {
    if (!open) {
      setSelectedAgents([]);
      setSelectedTasks([]);
    }
  }, [open]);

  const handleAgentToggle = (agent: Agent) => {
    setSelectedAgents((prev) => toggleItem(prev, agent, (a) => a.id === agent.id));
  };

  const handleTaskToggle = (task: Task) => {
    setSelectedTasks((prev) => toggleItem(prev, task, (t) => t.id === task.id));
  };

  const handlePlaceAgents = () => {
    if (onAgentSelect) {
      onAgentSelect(selectedAgents);
      setSelectedAgents([]);
      onClose();
    }
  };

  const handlePlaceTasks = () => {
    if (onTaskSelect) {
      onTaskSelect(selectedTasks);
      setSelectedTasks([]);
      onClose();
    }
  };

  const handleSelectAllAgents = () => {
    setSelectedAgents(selectedAgents.length === agents.length ? [] : [...agents]);
  };

  const handleSelectAllTasks = () => {
    setSelectedTasks(selectedTasks.length === tasks.length ? [] : [...tasks]);
  };

  return {
    selectedAgents, setSelectedAgents, selectedTasks, setSelectedTasks,
    handleAgentToggle, handleTaskToggle, handlePlaceAgents, handlePlaceTasks,
    handleSelectAllAgents, handleSelectAllTasks,
  };
}
