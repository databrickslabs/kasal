import { useState, useEffect } from 'react';
import { GroupService } from '../../../../api/groups/GroupService';
import { DatabricksService, DatabricksConfig } from '../../../../api/databricks/DatabricksService';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import { MemoryBackendConfig } from '../../../../types/config/memoryBackend';
import { usePermissionStore } from '../../../../store/permissions';
import { isPersonalWorkspaceId, usePersonalGroupId } from '../../../../store/user';
import { ToolService, Tool as ServiceTool } from '../../../../api/tools/ToolService';
import { MCPService } from '../../../../api/tools/MCPService';
import type { MCPServerConfig } from '../../../../types/config/mcp';
import { apiClient } from '../../../../shared/api/client';
import type { MLflowSettings } from '../../../../types/config/mlflow';
import { getTabGroupId } from '../../../../shared/api/tabGroup';
import type { WorkspaceInfo } from './workspaceOverviewModel';

const PERSONAL_SPACE_INFO: WorkspaceInfo = {
  name: 'Personal Space',
  description: 'Your Personal Space',
  is_default: true,
  member_count: 1,
};

/** Apply an optional setting; when it cannot be read, note that it is missing and carry on. */
async function loadOptional<T>(load: () => Promise<T>, apply: (loaded: T) => void, missingNote: string) {
  try {
    apply(await load());
  } catch {
    console.log(missingNote);
  }
}

/** The teamspace's details, the Personal Space card, or null when the group is not among the user's. */
async function fetchWorkspaceInfo(selectedGroupId: string | null, isPersonalWorkspace: boolean): Promise<WorkspaceInfo | null> {
  if (!selectedGroupId || isPersonalWorkspace) {
    // Personal workspace info
    return { ...PERSONAL_SPACE_INFO };
  }
  const groups = await GroupService.getInstance().getMyGroups();
  const currentGroup = groups.find(g => g.id === selectedGroupId);
  if (!currentGroup) return null;
  return {
    name: currentGroup.name,
    description: currentGroup.description,
    member_count: currentGroup.user_count,
    created_at: currentGroup.created_at
  };
}

/** The teamspace's MLflow settings, reloaded when the teamspace changes (null while loading or unavailable). */
function useMlflowSettings(selectedGroupId: string | null) {
  const [mlflowSettings, setMLflowSettings] = useState<MLflowSettings | null>(null);
  useEffect(() => {
    let current = true;
    setMLflowSettings(null);
    // Use the same settings as the MLflow page, including installation defaults
    // and explicit teamspace overrides. Legacy Databricks flags are not current.
    void apiClient.get<MLflowSettings>('/mlflow/settings').then(({ data }) => {
      if (current) setMLflowSettings(data);
    }).catch(() => {
      if (current) setMLflowSettings(null);
    });
    return () => { current = false; };
  }, [selectedGroupId]);
  return mlflowSettings;
}

/** The selected teamspace's details and the state of each of its integrations. */
export function useWorkspaceOverviewData() {
  const [loading, setLoading] = useState(true);
  const [workspaceInfo, setWorkspaceInfo] = useState<WorkspaceInfo | null>(null);
  const [databricksConfig, setDatabricksConfig] = useState<DatabricksConfig | null>(null);
  const [memoryConfig, setMemoryConfig] = useState<MemoryBackendConfig | null>(null);
  const [tools, setTools] = useState<ServiceTool[]>([]);
  const [mcpServers, setMcpServers] = useState<MCPServerConfig[]>([]);
  const [error, setError] = useState<string | null>(null);

  const selectedGroupId = getTabGroupId();
  const personalGroupId = usePersonalGroupId();
  const isPersonalWorkspace = isPersonalWorkspaceId(selectedGroupId, personalGroupId);
  const userRole = usePermissionStore(state => state.userRole);

  const loadWorkspaceInfo = async () => {
    try {
      setLoading(true);
      setError(null);
      // Load workspace/group information (kept as is when the group is not found)
      const info = await fetchWorkspaceInfo(selectedGroupId, isPersonalWorkspace);
      if (info) setWorkspaceInfo(info);
      await loadOptional(() => DatabricksService.getInstance().getDatabricksConfig(), setDatabricksConfig, 'No Databricks configuration found');
      await loadOptional(() => MemoryBackendService.getConfig(), setMemoryConfig, 'No memory backend configuration found');
      // Tools enabled for this workspace (effective list from backend)
      await loadOptional(() => ToolService.listEnabledTools(), setTools, 'No enabled tools found');
      // MCP servers for this workspace (effective list)
      await loadOptional(() => MCPService.getInstance().getMcpServers(), (resp) => setMcpServers(resp.servers || []), 'No MCP servers found');
    } catch (err) {
      console.error('Error loading workspace info:', err);
      setError('Failed to load teamspace information');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    const loadInfo = async () => {
      await loadWorkspaceInfo();
    };
    loadInfo();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedGroupId]);

  const mlflowSettings = useMlflowSettings(selectedGroupId);

  return {
    loading,
    error,
    workspaceInfo,
    databricksConfig,
    mlflowSettings,
    memoryConfig,
    tools,
    mcpServers,
    isPersonalWorkspace,
    userRole,
  };
}

export type WorkspaceOverviewData = ReturnType<typeof useWorkspaceOverviewData>;
