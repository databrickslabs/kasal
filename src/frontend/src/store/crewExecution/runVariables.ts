import type { Node } from 'reactflow';
import { placeholdersInFlowNodes } from '../../utils/flowInputs';
import type { ExecutionKind } from './types';

/**
 * Config keys holding raw pipeline/SQL/YAML content. Their {placeholder}
 * patterns are part of the config syntax, not Kasal execution variables.
 */
const RAW_CONTENT_KEYS = new Set([
  'config_json', 'measures_json', 'mquery_json', 'relationships_json',
  'scan_data_json', 'yaml_specs_json', 'sql_specs_json', 'dax_measures_json',
]);

/** Whether a field holds a {placeholder}. The pattern's lastIndex is reset first. */
const hasPlaceholder = (field: unknown, pattern: RegExp): boolean => {
  if (!field || typeof field !== 'string') return false;
  pattern.lastIndex = 0;
  const matches = pattern.test(field);
  if (matches) {
    console.log('[CrewExecution] Found variable in field:', field);
  }
  return matches;
};

/** The string values of a node's tool_configs, minus raw-content keys. */
const toolConfigStrings = (data: Record<string, unknown>): string[] => {
  const toolConfigs = (data.tool_configs || (data.task as Record<string, unknown>)?.tool_configs) as Record<string, Record<string, unknown>> | undefined;
  if (!toolConfigs || typeof toolConfigs !== 'object') return [];
  const values: string[] = [];
  Object.values(toolConfigs).forEach(toolCfg => {
    if (toolCfg && typeof toolCfg === 'object') {
      Object.entries(toolCfg).forEach(([key, val]) => {
        if (!RAW_CONTENT_KEYS.has(key) && val && typeof val === 'string') {
          values.push(val);
        }
      });
    }
  });
  return values;
};

/** Whether one crew canvas node (agent or task) carries a {placeholder}. */
const crewNodeHasVariables = (node: Node, pattern: RegExp): boolean => {
  if (node.type !== 'agentNode' && node.type !== 'taskNode') return false;
  const data = node.data as Record<string, unknown>;
  const fieldsToCheck = [
    data.role,
    data.goal,
    data.backstory,
    data.description,
    data.expected_output,
    data.label,
    // Also collect string values from tool_configs (e.g. {user_question} in Reducer config).
    ...toolConfigStrings(data),
  ];

  console.log('[CrewExecution] Checking node:', node.id, 'type:', node.type);
  const hasVar = fieldsToCheck.some(field => hasPlaceholder(field, pattern));
  if (hasVar) {
    console.log('[CrewExecution] Node has variables:', node.id);
  }
  return hasVar;
};

/**
 * Whether a run needs the input-variables dialog. A flow's placeholders are
 * found by the deep walk in utils/flowInputs; a crew's on its agent and task nodes.
 */
export const hasRunVariables = (type: ExecutionKind, nodes: Node[]): boolean => {
  if (type === 'flow') {
    return placeholdersInFlowNodes(nodes).length > 0;
  }
  const pattern = /\{([a-zA-Z_][a-zA-Z0-9_-]*)\}/g;
  return nodes.some(node => crewNodeHasVariables(node, pattern));
};
