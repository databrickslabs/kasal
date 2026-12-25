import { CrewNode } from '../../flows/components/index';
import AgentNode from '../../agents/components/AgentNode';
import ManagerNode from '../../agents/components/ManagerNode';
import TaskNode from '../../tasks/components/TaskNode';

// Node and edge types configuration.
// Register ALL custom node types, not just crewNode: a saved flow/crew loaded
// onto this canvas can contain agent/task/manager nodes, and any node whose
// `type` isn't in this map falls back to ReactFlow's bare default box (losing the
// rich card). Mirrors the shared registry in flow-config.ts.
// Exported for a regression test that guards the full registration (a missing
// type silently degrades loaded nodes to ReactFlow's bare default box).
export const nodeTypes = {
  crewNode: CrewNode,
  agentNode: AgentNode,
  taskNode: TaskNode,
  managerNode: ManagerNode,
};
