import type { Edge, Node } from 'reactflow';
import { AgentService } from '../../../../../api/workflow/AgentService';
import { CrewService } from '../../../../../api/workflow/CrewService';
import { FlowService } from '../../../../../api/workflow/FlowService';
import { TaskService } from '../../../../../api/workflow/TaskService';
import type { Agent } from '../../../../../types/workflow/agent';
import type { FlowConfiguration } from '../../../../../types/workflow/flow';
import type { Task } from '../../../../../types/workflow/task';
import { crewWithOwnRows } from './cloneCatalogCrew';

/** An agent record as written in an export file. */
export type ImportedAgent = Partial<Omit<Agent, 'id' | 'created_at'>>;

/** A task record as written in an export file. */
export type ImportedTask = Partial<Task>;

/** A crew record: the file's own name fields plus its canvas. */
export interface ImportedCrew {
  name?: string;
  title?: string;
  plan_name?: string;
  workflow_name?: string;
  nodes?: Node[];
  edges?: Edge[];
}

/** A crew entry in a bulk file; some exports wrap the crew under `crew`. */
export type ImportedCrewEntry = ImportedCrew & { crew?: ImportedCrew };

/** A flow record as written in an export file. */
export interface ImportedFlow {
  name?: string;
  crew_id?: string | number;
  nodes?: Node[];
  edges?: Edge[];
  flowConfig?: FlowConfiguration;
  flow_config?: FlowConfiguration;
}

/** The top-level shape of an imported JSON file. */
export interface BulkImportPayload {
  crews?: ImportedCrewEntry[];
  crew?: ImportedCrew;
  flows?: ImportedFlow[];
  agents?: ImportedAgent[];
  tasks?: ImportedTask[];
  name?: string;
  nodes?: Node[];
  edges?: Edge[];
}

/** How many of each kind an import created. */
export interface ImportCounts {
  agents: number;
  tasks: number;
  crews: number;
  flows: number;
}

/** Whether the parsed file is a bare crew object rather than a bulk container. */
function isSingleCrewObject(data: BulkImportPayload): boolean {
  return Boolean(data.name)
    && Boolean(data.nodes)
    && Array.isArray(data.nodes)
    && Boolean(data.edges)
    && Array.isArray(data.edges)
    && !data.crews
    && !data.flows;
}

/** Parses an import file, wrapping a single crew and rejecting files with nothing to import. */
export function parseBulkImport(text: string): BulkImportPayload {
  let bulkData = JSON.parse(text) as BulkImportPayload;

  // Auto-detect single crew object and wrap it
  // A single crew has: name, nodes, edges, and optionally agent_ids/task_ids
  if (isSingleCrewObject(bulkData)) {
    console.log('Detected single crew object, wrapping in crews array');
    bulkData = { crews: [bulkData] };
  }

  if (!bulkData.crews && !bulkData.flows && !bulkData.agents && !bulkData.tasks && !bulkData.crew) {
    throw new Error('Invalid import data: no valid data found');
  }
  return bulkData;
}

/** Saves an imported flow; a missing crew id falls back to 0, as before. */
export async function saveImportedFlow(flow: ImportedFlow): Promise<void> {
  await FlowService.saveFlow({
    name: flow.name ?? '',
    crew_id: (flow.crew_id || 0) as string,
    nodes: flow.nodes || [],
    edges: flow.edges || [],
    flowConfig: flow.flowConfig || flow.flow_config
  });
}

/** The create-agent input for an imported agent record. */
function agentCreateInput(agent: ImportedAgent & { name: string; role: string }) {
  return {
    name: agent.name,
    role: agent.role,
    backstory: agent.backstory || '',
    goal: agent.goal || '',
    verbose: agent.verbose || false,
    allow_delegation: agent.allow_delegation || false,
    tools: agent.tools || [],
    max_iter: agent.max_iter || 15,
    // The file may hold null here; the cast keeps the runtime value as written.
    max_rpm: (agent.max_rpm || null) as number | undefined,
    llm: agent.llm || '',
    cache: agent.cache !== undefined ? agent.cache : true,
    allow_code_execution: agent.allow_code_execution || false,
    code_execution_mode: agent.code_execution_mode || 'safe'
  };
}

async function importAgents(agents: ImportedAgent[] | undefined, counts: ImportCounts): Promise<void> {
  if (!Array.isArray(agents)) return;
  for (const agent of agents) {
    if (agent.name && agent.role) {
      await AgentService.createAgent(agentCreateInput({ ...agent, name: agent.name, role: agent.role }));
      counts.agents++;
    }
  }
}

async function importTasks(tasks: ImportedTask[] | undefined, counts: ImportCounts): Promise<void> {
  if (!Array.isArray(tasks)) return;
  for (const task of tasks) {
    if (task.description) {
      await TaskService.createTask({
        name: task.name || task.description.slice(0, 50),
        description: task.description,
        expected_output: task.expected_output || '',
        tools: task.tools || [],
        agent_id: task.agent_id || null,
        async_execution: task.async_execution || false,
        // Imported JSON may carry null/empty values; cast to the service shape.
        context: (task.context || null) as string[],
        config: (task.config || {}) as Task['config']
      });
      counts.tasks++;
    }
  }
}

/** Creates one crew, renaming on a 409 conflict instead of aborting. */
async function importCrewRecord(record: ImportedCrew, counts: ImportCounts): Promise<void> {
  const baseName = record.name
    || record.title
    || record.plan_name
    || record.workflow_name
    || `Imported Crew ${new Date().toISOString().slice(0,19).replace('T',' ')}`;
  let name = baseName;
  let attempt = 0;
  // The file's agent and task ids belong to another installation: create the rows here.
  const rows = await crewWithOwnRows({
    nodes: record.nodes || [],
    edges: record.edges || []
  });
  while (true) {
    try {
      await CrewService.saveCrew({ name, ...rows });
      counts.crews++;
      return;
    } catch (err: unknown) {
      const status = (err as { response?: { status?: number } })?.response?.status;
      if (status === 409) {
        attempt++;
        name = `${baseName} (${attempt})`;
      } else {
        throw err;
      }
    }
  }
}

async function importCrews(payload: BulkImportPayload, counts: ImportCounts): Promise<void> {
  if (Array.isArray(payload.crews)) {
    for (const c of payload.crews) {
      await importCrewRecord(c?.crew ?? c, counts);
    }
  } else if (payload.crew) {
    await importCrewRecord(payload.crew, counts);
  }
}

async function importFlows(flows: ImportedFlow[] | undefined, counts: ImportCounts): Promise<void> {
  if (!Array.isArray(flows)) return;
  for (const flow of flows) {
    if (flow.name) {
      await saveImportedFlow(flow);
      counts.flows++;
    }
  }
}

/**
 * Imports a parsed bulk payload. Agents go first (tasks may reference them),
 * then tasks, crews and flows.
 */
export async function importBulkPayload(payload: BulkImportPayload): Promise<ImportCounts> {
  const counts: ImportCounts = { agents: 0, tasks: 0, crews: 0, flows: 0 };
  await importAgents(payload.agents, counts);
  await importTasks(payload.tasks, counts);
  await importCrews(payload, counts);
  await importFlows(payload.flows, counts);
  return counts;
}

/** The success banner for an import, listing only the kinds that were created. */
export function summarizeImport(counts: ImportCounts): string {
  const parts: string[] = [];
  if (counts.agents > 0) parts.push(`${counts.agents} agents`);
  if (counts.tasks > 0) parts.push(`${counts.tasks} tasks`);
  if (counts.crews > 0) parts.push(`${counts.crews} crews`);
  if (counts.flows > 0) parts.push(`${counts.flows} flows`);
  return `Import successful: ${parts.join(', ')} imported.`;
}
