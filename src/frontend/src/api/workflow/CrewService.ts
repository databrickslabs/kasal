import { isAxiosError } from 'axios';
import { apiClient as API } from '../../shared/api/client';

import { CrewResponse, Crew, CrewSaveData } from '../../types/workflow/crew';
import { CrewTask } from '../../types/workflow/crewPlan';
import { readShared } from '../../shared/api/sharedReads';
import { buildCrewPayload, collectCrewTasks, toSavedCrew } from './crewPayload';

/** Parse a logged request body; a body that is not JSON is shown as is. */
function parseLoggedBody(data: unknown): unknown {
  if (!data) return null;
  if (typeof data !== 'string') return data;
  try {
    return JSON.parse(data);
  } catch {
    return data;
  }
}

/** Log a failed crew write; never throws, so the caller rethrows the real error. */
function logCrewWriteError(action: string, error: unknown, withRequest: boolean): void {
  console.error(`Error ${action} crew:`, error);
  if (!isAxiosError(error) || !error.response) return;
  const errorData = error.response.data;
  console.error('Server validation error details:', {
    status: error.response.status,
    data: errorData,
    detail: errorData?.detail,
    fullDetail: JSON.stringify(errorData?.detail, null, 2)
  });
  if (!withRequest) return;
  console.error('Request data that caused error:', {
    url: error.config?.url,
    method: error.config?.method,
    data: error.config?.data,
    rawData: parseLoggedBody(error.config?.data)
  });
}

export class CrewService {
  static async getCrews(): Promise<CrewResponse[]> {
    try {
      // Shared: several builder panels list the crews as the page opens.
      return await readShared<CrewResponse[]>('/crews', () => API.get('/crews'));
    } catch (error) {
      console.error('Error fetching crews:', error);
      throw error;
    }
  }

  static async getCrew(id: string): Promise<CrewResponse> {
    try {
      const response = await API.get(`/crews/${id}`);
      return response.data;
    } catch (error) {
      console.error('Error fetching specific crew:', error);
      throw error;
    }
  }

  /**
   * Duplicate an existing crew as a brand-new one under a different name.
   *
   * A crew is fully described by its nodes/edges plus execution config (agent
   * role/goal/backstory and task description/expected_output are embedded in
   * `node.data`), so a duplicate is just the source crew re-POSTed with a fresh
   * name — the backend assigns a new id. The copy references the same underlying
   * Agent/Task rows via `agent_ids`/`task_ids`, same as loading and re-saving a
   * crew does. `newName` must be unique (POST /crews returns 409 on a name clash
   * unless overwrite=true); the caller computes a non-colliding "… (copy)" name
   * from the catalog it already holds.
   */
  static async duplicateCrew(id: string, newName: string): Promise<CrewResponse> {
    // Deep clone through the backend so the copy gets its OWN agent/task rows.
    // The old client-side re-POST referenced the source crew's agent_ids/task_ids,
    // so editing the "copy" mutated the original's underlying rows.
    return this.cloneCrew(id, newName);
  }

  /**
   * Clone a crew into a NEW, independent crew ("Save as new crew") via
   * `POST /crews/{id}/clone`. The backend duplicates the crew's agents and tasks
   * (new rows) and rebuilds the canvas with the clone's IDs, so editing the copy
   * never changes the original. `name` is optional — the backend defaults to
   * "<original> (copy)" and returns 409 on a name clash so the caller can prompt
   * for a different name.
   */
  static async cloneCrew(id: string, name?: string): Promise<CrewResponse> {
    try {
      const response = await API.post(`/crews/${id}/clone`, { name: name ?? null });
      return response.data;
    } catch (error) {
      console.error('Error cloning crew:', error);
      throw error;
    }
  }

  static async getTasks(crewId: string): Promise<CrewTask[]> {
    try {
      const response = await API.get(`/crews/${crewId}`);
      const allTasks = collectCrewTasks(response.data, crewId);
      console.log(`Got ${allTasks.length} tasks for crew ${crewId}`);
      return allTasks;
    } catch (error) {
      console.error('Error fetching tasks:', error);
      return [];
    }
  }

  static async saveCrew(crew: CrewSaveData): Promise<Crew> {
    try {
      console.log('Agent nodes before processing:', crew.nodes
        .filter(node => node.type === 'agentNode')
        .map(node => ({
          id: node.id,
          label: node.data?.label,
          knowledge_sources: node.data?.knowledge_sources || []
        })));
      const crewData = buildCrewPayload(crew);
      console.log('Extracted agent_ids:', crewData.agent_ids);
      console.log('Extracted task_ids:', crewData.task_ids);

      const response = await API.post('/crews', crewData);
      return toSavedCrew(response.data, crewData);
    } catch (error) {
      logCrewWriteError('saving', error, true);
      throw error;
    }
  }

  static async updateCrew(id: string, crew: CrewSaveData): Promise<Crew> {
    try {
      const updateData = buildCrewPayload(crew);
      const response = await API.put(`/crews/${id}`, updateData);
      return toSavedCrew(response.data, updateData);
    } catch (error) {
      logCrewWriteError('updating', error, false);
      throw error;
    }
  }

  static async deleteCrew(id: string): Promise<boolean> {
    try {
      await API.delete(`/crews/${id}`);
      return true;
    } catch (error) {
      console.error('Error deleting crew:', error);
      return false;
    }
  }
}

export interface CrewFeedbackSummaryEntry {
  crew_id: string;
  up: number;
  down: number;
}

export interface CrewFeedbackEntry {
  id: string;
  crew_id: string;
  rating: 'up' | 'down';
  comment?: string | null;
  created_at: string;
  group_email?: string | null;
}

/** Thumbs feedback left from chat mode, reviewed here in the catalog. */
export class CrewFeedbackService {
  static async getSummary(): Promise<CrewFeedbackSummaryEntry[]> {
    const response = await API.get<CrewFeedbackSummaryEntry[]>('/crews/feedback-summary');
    return response.data || [];
  }

  static async getForCrew(crewId: string): Promise<CrewFeedbackEntry[]> {
    const response = await API.get<CrewFeedbackEntry[]>(`/crews/${crewId}/feedback`);
    return response.data || [];
  }
}
