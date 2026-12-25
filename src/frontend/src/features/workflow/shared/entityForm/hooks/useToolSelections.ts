/**
 * Selection state both forms keep beside their `tool_configs`: the Genie space
 * and the MCP servers. Each change is mirrored into the configs record.
 */
import React, { useCallback, useState } from 'react';
import { mcpServerList, withoutToolConfig, type GenieSpace, type ToolConfigs } from '../toolConfigModel';

type SetToolConfigs = React.Dispatch<React.SetStateAction<ToolConfigs>>;

/** The selected Genie space, kept in step with the GenieTool config. */
export const useGenieSpaceSelection = (setToolConfigs: SetToolConfigs) => {
  const [selectedGenieSpace, setSelectedGenieSpace] = useState<GenieSpace | null>(null);

  // Update tool configs when space is selected
  const selectGenieSpace = useCallback((space: GenieSpace) => {
    setSelectedGenieSpace(space);
    setToolConfigs(prev => ({
      ...prev,
      GenieTool: { spaceId: space.id, spaceName: space.name },
    }));
  }, [setToolConfigs]);

  // Remove GenieTool config when space is removed
  const removeGenieSpace = useCallback(() => {
    setSelectedGenieSpace(null);
    setToolConfigs(prev => withoutToolConfig(prev, 'GenieTool'));
  }, [setToolConfigs]);

  return { selectedGenieSpace, setSelectedGenieSpace, selectGenieSpace, removeGenieSpace };
};

/**
 * The selected MCP servers. `toConfig` is the shape each form writes into
 * MCP_SERVERS while editing; both forms write the dict shape on save.
 */
export const useMcpServerSelection = (setToolConfigs: SetToolConfigs, toConfig: (servers: string[]) => unknown) => {
  const [selectedMcpServers, setSelectedMcpServers] = useState<string[]>([]);

  const applyServers = useCallback((servers: string[]) => {
    setSelectedMcpServers(servers);
    setToolConfigs(prev => ({ ...prev, MCP_SERVERS: toConfig(servers) }));
  }, [setToolConfigs, toConfig]);

  const removeMcpServer = useCallback((server: string) => {
    applyServers(selectedMcpServers.filter(s => s !== server));
  }, [applyServers, selectedMcpServers]);

  // Update tool configs when MCP servers change
  const changeMcpServers = useCallback((servers: string | string[] | null) => {
    applyServers(mcpServerList(servers));
  }, [applyServers]);

  return { selectedMcpServers, setSelectedMcpServers, removeMcpServer, changeMcpServers };
};
