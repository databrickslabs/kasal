import type { Edge, Node } from 'reactflow';
import { groupsToPython, pythonToGroups, type ConditionGroup } from '../../../../../utils/conditionGroups';
import { schemaToRoutableFields, type RoutableField } from '../../../../../utils/schemaFields';
import type { Schema } from '../../../../../types/workflow/schema';
import type { FlowOutputContract } from '../FlowOutputSchema';
import type {
  AggregatedSourceTasks,
  EdgeConfig,
  EdgeFormState,
  EdgeTask,
  FlowLogicType,
  HITLConfig,
} from './edgeConfigTypes';

const DEFAULT_HITL_MESSAGE = 'Please review and approve to continue';
const DAY_SECONDS = 86400; // 24 hours default
const HOUR_SECONDS = 3600;

export const DEFAULT_HITL: HITLConfig = {
  enabled: false,
  message: DEFAULT_HITL_MESSAGE,
  timeout_seconds: DAY_SECONDS,
  timeout_action: 'auto_reject',
  require_comment: false,
};

export const INITIAL_EDGE_FORM: EdgeFormState = {
  logicType: 'NONE',
  routerConditions: [],
  isDefaultRoute: false,
  description: '',
  listenToTaskIds: [],
  targetTaskIds: [],
  routerSchema: '',
  outputContract: null,
  saveError: null,
  hitl: DEFAULT_HITL,
};

/** The two crews an edge joins and the tasks the dialog lists for them. */
export interface EdgeEndpoints {
  sourceNode: Node | null | undefined;
  targetNode: Node | null | undefined;
  targetTasks: EdgeTask[];
  /** All source tasks as a flat list; the last is the crew's final task. */
  allSourceTasks: EdgeTask[];
  finalSourceTask: EdgeTask | undefined;
  /** Several upstream connections join at this edge. */
  isJoin: boolean;
  sourceCrewName: string;
  /** Stable id keys for the auto-include effect (avoids array-identity churn in deps). */
  sourceTaskIdsKey: string;
  targetTaskIdsKey: string;
}

/**
 * How many upstream connections join at this edge.
 *
 * AND/OR describe a JOIN: wait for all of several sources, or fire when any
 * of them completes. That is a property of the connection, not of the crew
 * behind it — a crew with two tasks is still ONE source, and it finishes when
 * it finishes. Counting its tasks instead disabled "None (Default)" for every
 * ordinary edge out of a multi-task crew and silently forced AND.
 *
 * `aggregatedSourceTasks` is already one entry per source crew: several only
 * for a merge group, which IS the real join.
 */
const countSources = (aggregatedSourceTasks: AggregatedSourceTasks[], fallbackSourceTasks: EdgeTask[]): number => {
  if (aggregatedSourceTasks.length > 0) return aggregatedSourceTasks.length;
  return fallbackSourceTasks.length > 0 ? 1 : 0;
};

const idsKey = (tasks: EdgeTask[]): string => JSON.stringify(tasks.map(t => t.id));

/** The task ids an `EdgeEndpoints` id key was built from. */
export const idsFromKey = (key: string): string[] => JSON.parse(key) as string[];

/** Resolves the edge's source and target crews from the canvas nodes. */
export const resolveEdgeEndpoints = (
  edge: Edge | null,
  nodes: Node[],
  aggregatedSourceTasks: AggregatedSourceTasks[],
): EdgeEndpoints => {
  const targetNode = edge ? nodes.find(n => n.id === edge.target) : null;
  const sourceNode = edge ? nodes.find(n => n.id === edge.source) : null;
  const targetTasks: EdgeTask[] = targetNode?.data?.allTasks || [];
  // Use aggregated source tasks if provided, otherwise fall back to single source
  const fallbackSourceTasks: EdgeTask[] = sourceNode?.data?.allTasks || [];
  const allSourceTasks = aggregatedSourceTasks.length > 0
    ? aggregatedSourceTasks.flatMap(g => g.tasks)
    : fallbackSourceTasks;
  return {
    sourceNode,
    targetNode,
    targetTasks,
    allSourceTasks,
    finalSourceTask: allSourceTasks[allSourceTasks.length - 1],
    isJoin: countSources(aggregatedSourceTasks, fallbackSourceTasks) > 1,
    sourceCrewName: aggregatedSourceTasks[0]?.crewName
      || sourceNode?.data?.crewName
      || sourceNode?.data?.label
      || 'the source crew',
    sourceTaskIdsKey: idsKey(allSourceTasks),
    targetTaskIdsKey: idsKey(targetTasks),
  };
};

// Use explicit boolean checks to handle false values correctly.
const hitlFromEdgeData = (hitl: Partial<HITLConfig> | undefined): HITLConfig => {
  if (!hitl) return DEFAULT_HITL;
  return {
    enabled: hitl.enabled === true,
    message: hitl.message || DEFAULT_HITL_MESSAGE,
    timeout_seconds: hitl.timeout_seconds || DAY_SECONDS,
    timeout_action: hitl.timeout_action || 'auto_reject',
    require_comment: hitl.require_comment === true,
  };
};

/**
 * The form an edge opens with: its saved configuration, or the defaults when
 * it has none. The flow-local output contract is only replaced when the edge
 * carries data.
 */
export const loadEdgeForm = (
  prev: EdgeFormState,
  edgeData: Edge['data'] | undefined,
  contract: FlowOutputContract | undefined,
): EdgeFormState => {
  if (!edgeData) {
    return { ...INITIAL_EDGE_FORM, outputContract: prev.outputContract };
  }
  // Parse router condition from string to conditions array
  const routerCondStr = edgeData.routerCondition || '';
  return {
    logicType: edgeData.logicType || 'NONE',
    routerConditions: routerCondStr ? pythonToGroups(routerCondStr) : [],
    isDefaultRoute: edgeData.isDefaultRoute === true,
    description: edgeData.description || '',
    listenToTaskIds: edgeData.listenToTaskIds || [],
    targetTaskIds: edgeData.targetTaskIds || [],
    outputContract: contract || null,
    routerSchema: contract?.name || edgeData.routerSchema || '',
    saveError: null,
    hitl: hitlFromEdgeData(edgeData.hitl),
  };
};

/** The logic type once the edge becomes (or stops being) a join. */
export const joinAdjustedLogicType = (isJoin: boolean, logicType: FlowLogicType): FlowLogicType => {
  // Several sources have to be combined somehow; AND is the safe default.
  if (isJoin && logicType === 'NONE') return 'AND';
  // A single source needs no join — sequential is the default again.
  if (!isJoin && (logicType === 'AND' || logicType === 'OR')) return 'NONE';
  return logicType;
};

/**
 * The schema the router routes on. A flow-local output contract wins over a
 * catalog schema of the same name.
 */
export const resolveRouterSchema = (form: EdgeFormState, schemas: Schema[]) => {
  const localSchema = form.outputContract?.name === form.routerSchema ? form.outputContract : null;
  const selectedSchema = localSchema || schemas.find(s => s.name === form.routerSchema);
  // Every value the schema can be routed on, including those nested in an
  // object or repeated across a list. This used to be the schema's TOP-LEVEL
  // scalar properties only, which meant a schema shaped like real model output
  // offered nothing at all and Save stayed disabled.
  const schemaFields = schemaToRoutableFields(selectedSchema?.schema_definition);
  return { localSchema, selectedSchema, schemaFields };
};

export type RouterSchemaSelection = ReturnType<typeof resolveRouterSchema>;

/** Save stays disabled for a conditional route without a schema or a condition. */
export const isSaveBlocked = (form: EdgeFormState): boolean =>
  form.logicType === 'ROUTER' && !form.isDefaultRoute && (!form.routerSchema || form.routerConditions.length === 0);

const conditionPath = (group: ConditionGroup, field: string): string =>
  group.subject ? `${group.subject}[].${field}` : field;

/** True when a condition names a field the schema no longer offers. */
export const hasRemovedRoutingField = (groups: ConditionGroup[], fields: RoutableField[]): boolean =>
  groups.some(group => group.terms.some(term => !fields.some(field => field.path === conditionPath(group, term.field))));

const applyRouterConfig = (
  config: EdgeConfig,
  form: EdgeFormState,
  routerConditionStr: string,
  localSchema: FlowOutputContract | null,
) => {
  config.isDefaultRoute = form.isDefaultRoute;
  // The fallback runs precisely when nothing else matched, so it carries no
  // condition of its own.
  if (routerConditionStr && !form.isDefaultRoute) config.routerCondition = routerConditionStr;
  if (form.routerSchema) config.routerSchema = form.routerSchema;
  config.outputContract = localSchema;
  if (localSchema) config.stateMappings = []; // Flow contracts expose their fields directly.
};

/** The EdgeConfig the dialog saves for the current form. */
export const buildEdgeConfig = (
  form: EdgeFormState,
  edgeData: Edge['data'] | undefined,
  localSchema: FlowOutputContract | null,
): EdgeConfig => {
  const routerConditionStr = groupsToPython(form.routerConditions);
  const config: EdgeConfig = {
    logicType: form.logicType,
    description: form.description,
    listenToTaskIds: form.listenToTaskIds,
    targetTaskIds: form.targetTaskIds,
    // Preserve legacy persistence for saved flows. Recovery checkpoints are automatic.
    checkpoint: edgeData?.checkpoint === true || form.hitl.enabled,
    hitl: { ...form.hitl },
  };
  if (form.logicType === 'ROUTER') {
    applyRouterConfig(config, form, routerConditionStr, localSchema);
  }
  return config;
};

/** The approval timeout as minutes, hours or days. */
export const formatTimeout = (seconds: number): string => {
  if (seconds < HOUR_SECONDS) return `${Math.floor(seconds / 60)} minutes`;
  if (seconds < DAY_SECONDS) return `${Math.floor(seconds / HOUR_SECONDS)} hours`;
  return `${Math.floor(seconds / DAY_SECONDS)} days`;
};

/** The typed timeout, or a day when the field is cleared. */
export const parseTimeout = (value: string): number => parseInt(value) || DAY_SECONDS;
