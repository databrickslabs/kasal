import { generateWithTrace } from '../execution/builderGeneration';
import { apiClient } from '../../shared/api/client';
import { FlowResponse, Flow, FlowSaveData } from '../../types/workflow/flow';
import type { FlowDraft } from '../../features/workflow/assistant/types';
import { v4 as uuidv4 } from 'uuid';
import { logger } from '../../utils/logger';
import {
  adoptFlowConfig,
  adoptFlowConfigOnNodes,
  emptyFlowConfig,
  formatFlowId,
  hasResponse,
  normaliseFlowConfig,
  normaliseFlowEdges,
  normaliseFlowNodes,
  responseDetail,
} from './flowPayload';

// Create a specialized logger for this module
const flowLogger = logger.createChild('FlowService');

/** What `FlowService.generateFlow` needs to draft a flow from a prompt. */
export interface FlowGenerationRequest {
  prompt: string;
  model: string;
  currentCrewIds: string[];
  signal?: AbortSignal;
  /** When set, generation streams a trace and this receives its job id. */
  onStarted?: (jobId: string) => void;
  sessionId?: string;
  mcpServers?: string[];
  tools?: string[];
}

/** `formatFlowId`, logging when it had to put the dashes back. */
function formatLoggedFlowId(id: string, purpose: string): string {
  const formattedId = formatFlowId(id);
  if (formattedId !== id) console.log(`Converting string ID ${id} to proper UUID format${purpose}`);
  return formattedId;
}

/** A crew id the backend accepts: a numeric id is replaced by a fresh UUID. */
function crewIdForSave(crewId: FlowSaveData['crew_id'] | number): string {
  if (typeof crewId !== 'number' && !/^\d+$/.test(crewId)) return crewId;
  flowLogger.debug(`Converting numeric crew_id ${crewId} to UUID format`);
  const generated = uuidv4();
  flowLogger.debug(`Generated UUID for crew_id: ${generated}`);
  return generated;
}

function assertSavable(flow: FlowSaveData): void {
  if (!flow.name) throw new Error('Flow name is required');
  if (flow.crew_id === undefined || flow.crew_id === null) throw new Error('Crew ID is required');
  if (!Array.isArray(flow.nodes)) throw new Error('Nodes must be an array');
  if (!Array.isArray(flow.edges)) throw new Error('Edges must be an array');
}

/** The `POST /flows` body; `saveFlow` traces every item it normalises. */
function buildNewFlowBody(flow: FlowSaveData) {
  const crew_id = crewIdForSave(flow.crew_id);
  flowLogger.debug('Incoming flow data:', {
    name: flow.name,
    crew_id: crew_id,
    nodes: flow.nodes.length,
    edges: flow.edges.length,
    hasFlowConfig: !!flow.flowConfig
  });
  const trace = (message: string, value: unknown) => flowLogger.debug(message, value);
  const flow_config = flow.flowConfig
    ? normaliseFlowConfig(flow.flowConfig, flow.name, trace)
    : emptyFlowConfig(flow.name);
  return {
    name: flow.name,
    crew_id: crew_id,
    nodes: normaliseFlowNodes(flow.nodes, trace),
    edges: normaliseFlowEdges(flow.edges, trace),
    flow_config
  };
}

/** Turn a rejected `POST /flows` into the error `saveFlow` reports. */
function saveRequestError(error: unknown): Error {
  if (hasResponse(error)) {
    flowLogger.error('Server validation error details:', {
      status: error.response?.status,
      statusText: error.response?.statusText,
      data: error.response?.data
    });
    return new Error(`Server validation error: ${JSON.stringify(error.response?.data)}`);
  }
  return error instanceof Error ? error : new Error('Unknown error occurred');
}

/**
 * The config a canvas save sends to `PUT /flows/{id}`.
 *
 * Keys the CANVAS does not produce, but the flow has, must survive a save.
 * `outcomes` is written on the publish page and `state` in the edge dialog; the
 * config rebuilt from nodes and edges knows about neither, so saving the canvas
 * would silently drop both. Read the stored config and merge the rebuild over
 * it, rather than listing the keys to keep — that list is what dropped
 * `routers` for however long nobody noticed.
 */
async function mergedFlowConfig(formattedId: string, flow: FlowSaveData) {
  if (!flow.flowConfig) return undefined;
  let stored: Record<string, unknown> = {};
  try {
    const existing = await FlowService.getFlow(formattedId);
    stored = ((existing?.flowConfig ?? existing?.flow_config) || {}) as Record<string, unknown>;
  } catch {
    // A flow we cannot read is one we cannot merge with; the rebuild alone
    // is still a correct config, just without anything authored elsewhere.
  }
  return { ...stored, ...normaliseFlowConfig(flow.flowConfig, flow.name) };
}

function notify(message: string, severity: 'success' | 'error'): void {
  window.dispatchEvent(new CustomEvent('showNotification', { detail: { message, severity } }));
}

export class FlowService {
  static async generateFlow({
    prompt,
    model,
    currentCrewIds,
    signal,
    onStarted,
    sessionId,
    mcpServers = [],
    tools = [],
  }: FlowGenerationRequest): Promise<FlowDraft> {
    const body = { prompt, model, current_crew_ids: currentCrewIds, session_id: sessionId, mcp_servers: mcpServers, tools };
    if (onStarted) return generateWithTrace<FlowDraft>('flow', body, onStarted, signal);
    const response = await apiClient.post('/flows/generate', body, { timeout: 180000, signal });
    return response.data;
  }

  static async getFlows(): Promise<FlowResponse[]> {
    try {
      const response = await apiClient.get('/flows');
      // Map flow_config to flowConfig on each flow and on each of its nodes.
      return response.data.map((flow: FlowResponse) => adoptFlowConfigOnNodes(flow));
    } catch (error) {
      console.error('Error fetching flows:', error);
      return [];
    }
  }

  static async getFlow(id: string): Promise<FlowResponse | null> {
    try {
      // Validate the ID before making the request
      if (!id || id.trim() === '') {
        console.error('Invalid flow ID provided:', id);
        return null;
      }
      const formattedId = formatLoggedFlowId(id, '');
      console.log(`Fetching flow with formatted UUID: ${formattedId}`);
      const response = await apiClient.get(`/flows/${formattedId}`);

      const flowData = response.data;
      if (!flowData || typeof flowData !== 'object') {
        console.error('Invalid flow data received from server');
        return null;
      }
      return adoptFlowConfigOnNodes(flowData);
    } catch (error) {
      console.error('Error fetching flow:', error);
      if (hasResponse(error)) {
        console.error(`Server returned status ${error.response?.status}:`, error.response?.data);
      }
      return null;
    }
  }

  static async saveFlow(flow: FlowSaveData): Promise<Flow> {
    try {
      flowLogger.info('Saving new flow with name:', flow.name);
      assertSavable(flow);
      const data = buildNewFlowBody(flow);
      flowLogger.debug('Sending flow data to backend:', {
        name: data.name,
        crew_id: data.crew_id,
        nodesCount: data.nodes.length,
        edgesCount: data.edges.length
      });

      const response = await apiClient.post('/flows', data).catch((error: unknown) => {
        throw saveRequestError(error);
      });
      flowLogger.info('Flow created successfully:', response.data.id);
      return adoptFlowConfig(response.data);
    } catch (error) {
      flowLogger.error('Error creating flow:', error);
      throw error instanceof Error ? error : new Error('Failed to save flow');
    }
  }

  static async updateFlow(id: string, flow: FlowSaveData): Promise<Flow> {
    try {
      const formattedId = formatLoggedFlowId(id, ' for update');
      console.log(`Updating flow with UUID: ${formattedId}`);

      // No flowConfig means "leave the stored one alone": the backend writes
      // `flow_config` whenever it is present, so sending `{}` used to wipe it.
      const flow_config = await mergedFlowConfig(formattedId, flow);
      const data = {
        name: flow.name,
        ...(flow.nodes ? { nodes: normaliseFlowNodes(flow.nodes) } : {}),
        ...(flow.edges ? { edges: normaliseFlowEdges(flow.edges) } : {}),
        ...(flow_config ? { flow_config } : {})
      };
      console.log('Sending flow update data:', data);

      const response = await apiClient.put(`/flows/${formattedId}`, data);
      console.log('Flow updated successfully:', response.data);
      return adoptFlowConfig(response.data);
    } catch (error: unknown) {
      console.error('Error updating flow:', error);
      if (error instanceof Error) {
        throw new Error(`Failed to update flow: ${error.message}`);
      }
      throw new Error('Failed to update flow: Unknown error occurred');
    }
  }

  /**
   * Persist ONLY the flow's state declaration, leaving the canvas untouched.
   *
   * The declaration is a property of the FLOW, but it is edited from an edge
   * dialog whose Save button commits the edge to the canvas and nothing else.
   * Leaving it to ride along on the next flow save made it look like the toggle
   * did nothing: the user configured it, pressed the Save in front of them, and
   * the database never changed.
   *
   * `nodes` and `edges` are deliberately NOT sent. The backend writes only the
   * fields it is given, so an unsaved canvas edit is neither saved nor lost by
   * this call — which is what makes it safe to fire the moment the switch moves.
   */
  static async updateFlowState(
    id: string,
    state: Record<string, unknown> | undefined,
  ): Promise<boolean> {
    try {
      const existing = await FlowService.getFlow(id);
      if (!existing) return false;
      const current = (existing.flowConfig ?? existing.flow_config ?? {}) as Record<
        string,
        unknown
      >;
      // Read-modify-write on the SAVED config: anything else it carries —
      // routers, listeners, persistence — has to survive this.
      const flow_config = { ...current, ...(state ? { state } : {}) };
      if (!state) delete (flow_config as { state?: unknown }).state;

      await apiClient.put(`/flows/${id}`, { name: existing.name, flow_config });
      return true;
    } catch (error) {
      console.error('Error saving flow state declaration:', error);
      return false;
    }
  }

  /**
   * Persist what each crew in this flow DELIVERS, leaving the canvas alone.
   *
   * Written from the flow's publish page but stored on the FLOW, because the
   * selection that reads it runs for any conversational flow — published or
   * not. Only the one key is sent; `nodes` and `edges` are omitted, so an
   * unsaved canvas edit is neither saved nor lost by publishing.
   */
  static async updateFlowOutcomes(
    id: string,
    outcomes: Record<string, string>,
  ): Promise<boolean> {
    try {
      const existing = await FlowService.getFlow(id);
      if (!existing) return false;
      const current = (existing.flowConfig ?? existing.flow_config ?? {}) as Record<
        string,
        unknown
      >;
      // Empty lines are dropped rather than stored: a blank description is not
      // a description, and keeping it would make "described" look true.
      const kept = Object.fromEntries(
        Object.entries(outcomes).filter(([, text]) => (text || '').trim()),
      );
      await apiClient.put(`/flows/${id}`, {
        name: existing.name,
        flow_config: { ...current, outcomes: kept },
      });
      return true;
    } catch (error) {
      console.error('Error saving flow outcomes:', error);
      return false;
    }
  }

  static async deleteFlow(id: string): Promise<boolean> {
    try {
      const formattedId = formatLoggedFlowId(id, ' for deletion');
      // Always use force delete to avoid foreign key constraint issues
      console.log(`Force deleting flow with UUID: ${formattedId}`);
      await apiClient.delete(`/flows/${formattedId}?force=true`);

      // Signal UI to refresh the flows list
      window.dispatchEvent(new CustomEvent('refreshFlows'));
      notify('Flow deleted successfully.', 'success');
      return true;
    } catch (error: unknown) {
      console.error('Error deleting flow:', error);
      if (hasResponse(error)) {
        notify(responseDetail(error) || 'Failed to delete flow.', 'error');
      }
      return false;
    }
  }
}
