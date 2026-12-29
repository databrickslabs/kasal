/**
 * Props and node builders shared by the InputVariablesDialog test files.
 */
import { vi } from 'vitest';
import type { Node } from 'reactflow';

export const defaultProps = {
  open: true,
  onClose: vi.fn(),
  onConfirm: vi.fn(),
  nodes: [] as Node[],
};

// Helper to create mock nodes
export const createAgentNode = (id: string, data: Record<string, unknown>): Node => ({
  id,
  type: 'agentNode',
  position: { x: 0, y: 0 },
  data,
});

export const createTaskNode = (id: string, data: Record<string, unknown>): Node => ({
  id,
  type: 'taskNode',
  position: { x: 0, y: 0 },
  data,
});

export const createOtherNode = (id: string, type: string, data: Record<string, unknown>): Node => ({
  id,
  type,
  position: { x: 0, y: 0 },
  data,
});

// ITEMS_PER_SECTION = 20 in the component
export const createManyVariableNodes = (count: number): Node[] => {
  const varNames = Array.from({ length: count }, (_, i) => `var_${i + 1}`);
  const description = varNames.map(v => `{${v}}`).join(' ');
  return [createTaskNode('t1', { description })];
};
