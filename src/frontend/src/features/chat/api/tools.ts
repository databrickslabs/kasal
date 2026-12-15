import { getClient } from './client';
import { readShared } from '../../../shared/api/sharedReads';

export interface ToolInfo {
  id: number;
  title: string;
  description: string;
  enabled: boolean;
}

interface ToolListResponse {
  tools: ToolInfo[];
  count: number;
}

export async function fetchEnabledTools(): Promise<ToolInfo[]> {
  const data = await readShared<ToolListResponse>('/tools/enabled', () => getClient().get('/tools/enabled'));
  return data.tools;
}
