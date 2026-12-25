/**
 * TaskForm's tool state: `tool_configs`, the selections kept beside it, and
 * which tools are selected. Loaded from the saved task, and again whenever
 * its tools or configs change.
 */
import React, { useCallback, useEffect, useState } from 'react';
import type { Task } from '../../../../../../api/workflow/TaskService';
import {
  genieSpaceFromToolConfigs,
  hasSelectedTool,
  matchesToolIdOrTitle,
  mcpServersFromToolConfigs,
  withoutToolConfig,
  type GenieSpace,
  type ToolConfigs,
} from '../../../../shared/entityForm/toolConfigModel';
import { useGenieSpaceSelection, useMcpServerSelection } from '../../../../shared/entityForm/hooks/useToolSelections';
import {
  MIRRORED_CONFIG_KEYS,
  agentBricksEndpointFromToolConfigs,
  type AgentBricksEndpoint,
  type MirroredConfigKey,
  type TaskFormTool,
  type TaskToolSelections,
} from '../taskFormModel';

type MirroredConfigs = Partial<Record<MirroredConfigKey, unknown>>;

// TaskForm keeps MCP_SERVERS in the schema's dict shape while editing too.
const asServerDict = (servers: string[]) => ({ servers });

const withSavedMirroredConfigs = (prev: MirroredConfigs, toolConfigs: ToolConfigs): MirroredConfigs => {
  const saved = MIRRORED_CONFIG_KEYS.filter(key => toolConfigs[key]);
  if (saved.length === 0) return prev;
  return saved.reduce<MirroredConfigs>((next, key) => ({ ...next, [key]: toolConfigs[key] }), { ...prev });
};

/** The AgentBricks endpoint, kept in step with the AgentBricksTool config. */
const useAgentBricksEndpoint = (setToolConfigs: React.Dispatch<React.SetStateAction<ToolConfigs>>) => {
  const [selectedAgentBricksEndpoint, setSelectedAgentBricksEndpoint] = useState<AgentBricksEndpoint | null>(null);

  // Update tool configs when endpoint is selected
  const selectAgentBricksEndpoint = useCallback((endpoint: AgentBricksEndpoint) => {
    setSelectedAgentBricksEndpoint(endpoint);
    setToolConfigs(prev => ({ ...prev, AgentBricksTool: { endpointName: endpoint.id } }));
  }, [setToolConfigs]);

  // Remove AgentBricksTool config when endpoint is removed
  const removeAgentBricksEndpoint = useCallback(() => {
    setSelectedAgentBricksEndpoint(null);
    setToolConfigs(prev => withoutToolConfig(prev, 'AgentBricksTool'));
  }, [setToolConfigs]);

  return { selectedAgentBricksEndpoint, setSelectedAgentBricksEndpoint, selectAgentBricksEndpoint, removeAgentBricksEndpoint };
};

/** The configs held in their own state too (see MIRRORED_CONFIG_KEYS). */
const useMirroredConfigs = (setToolConfig: (key: string, config: unknown) => void) => {
  const [mirroredConfigs, setMirroredConfigs] = useState<MirroredConfigs>({});

  const mirroredValue = (key: MirroredConfigKey): unknown => mirroredConfigs[key] ?? {};

  const changeMirroredConfig = useCallback((key: MirroredConfigKey, config: unknown) => {
    setMirroredConfigs(prev => ({ ...prev, [key]: config }));
    setToolConfig(key, config);
  }, [setToolConfig]);

  const loadSavedMirroredConfigs = useCallback((toolConfigs: ToolConfigs) => {
    setMirroredConfigs(prev => withSavedMirroredConfigs(prev, toolConfigs));
  }, []);

  return { mirroredValue, changeMirroredConfig, loadSavedMirroredConfigs };
};

interface SavedToolLoaders {
  setFormData: React.Dispatch<React.SetStateAction<Task>>;
  setToolConfigs: React.Dispatch<React.SetStateAction<ToolConfigs>>;
  setSelectedGenieSpace: (space: GenieSpace) => void;
  setSelectedAgentBricksEndpoint: (endpoint: AgentBricksEndpoint) => void;
  loadSavedMirroredConfigs: (toolConfigs: ToolConfigs) => void;
  setSelectedMcpServers: (servers: string[]) => void;
}

/** Loads the saved task's tools and tool configs, again whenever they or the tool list change. */
const useLoadSavedTools = (initialData: Task | undefined, tools: TaskFormTool[], loaders: SavedToolLoaders) => {
  const initialTools = initialData?.tools;
  const initialToolConfigs = initialData?.tool_configs;
  const {
    setFormData, setToolConfigs, setSelectedGenieSpace, setSelectedAgentBricksEndpoint,
    loadSavedMirroredConfigs, setSelectedMcpServers,
  } = loaders;

  useEffect(() => {
    if (initialTools) {
      setFormData(prev => ({ ...prev, tools: initialTools }));
    }
    // Load tool_configs and set Genie space and Perplexity config if they exist
    if (!initialToolConfigs) return;
    setToolConfigs(initialToolConfigs);

    const genieSpace = genieSpaceFromToolConfigs(initialToolConfigs);
    if (genieSpace) setSelectedGenieSpace(genieSpace);

    // Check for AgentBricksTool config - try both endpointName and endpoint_name for compatibility
    const endpoint = agentBricksEndpointFromToolConfigs(initialToolConfigs);
    if (endpoint) setSelectedAgentBricksEndpoint(endpoint);

    loadSavedMirroredConfigs(initialToolConfigs);

    const mcpServers = mcpServersFromToolConfigs(initialToolConfigs);
    if (mcpServers) setSelectedMcpServers(mcpServers);
  }, [
    initialTools, initialToolConfigs, tools, setFormData, setToolConfigs, setSelectedGenieSpace,
    setSelectedAgentBricksEndpoint, loadSavedMirroredConfigs, setSelectedMcpServers,
  ]);
};

export const useTaskToolState = (
  initialData: Task | undefined,
  tools: TaskFormTool[],
  formData: Task,
  setFormData: React.Dispatch<React.SetStateAction<Task>>,
) => {
  const [toolConfigs, setToolConfigs] = useState<ToolConfigs>(initialData?.tool_configs || {});
  // One config record keyed by tool title, replacing 16 separate useState calls
  // that all did the same thing. `toolConfigs` is already seeded from
  // initialData, so loading a saved task needs no per-tool hydration either.
  const setToolConfig = useCallback((key: string, config: unknown) => {
    setToolConfigs(prev => ({ ...prev, [key]: config }));
  }, []);
  const genie = useGenieSpaceSelection(setToolConfigs);
  const agentBricks = useAgentBricksEndpoint(setToolConfigs);
  const mcp = useMcpServerSelection(setToolConfigs, asServerDict);
  const mirrored = useMirroredConfigs(setToolConfig);
  useLoadSavedTools(initialData, tools, {
    setFormData,
    setToolConfigs,
    setSelectedGenieSpace: genie.setSelectedGenieSpace,
    setSelectedAgentBricksEndpoint: agentBricks.setSelectedAgentBricksEndpoint,
    loadSavedMirroredConfigs: mirrored.loadSavedMirroredConfigs,
    setSelectedMcpServers: mcp.setSelectedMcpServers,
  });

  // Was inlined into all 16 submit blocks, twice each.
  const isToolSelected = useCallback((title: string) => (
    hasSelectedTool(formData.tools, tools, title, matchesToolIdOrTitle)
  ), [formData.tools, tools]);

  const selections: TaskToolSelections = {
    toolConfigs,
    genieSpace: genie.selectedGenieSpace,
    agentBricksEndpoint: agentBricks.selectedAgentBricksEndpoint,
    mcpServers: mcp.selectedMcpServers,
  };

  return {
    toolConfigs,
    selections,
    genie,
    agentBricks,
    mcp,
    setToolConfig,
    mirroredValue: mirrored.mirroredValue,
    changeMirroredConfig: mirrored.changeMirroredConfig,
    isToolSelected,
    // Remote Agent matches by id alone, as it always has.
    isRemoteAgentSelected: hasSelectedTool(formData.tools, tools, 'Remote Agent'),
    isGenieSpaceMissing: isToolSelected('GenieTool') && !genie.selectedGenieSpace,
    isAgentBricksEndpointMissing: isToolSelected('AgentBricksTool') && !agentBricks.selectedAgentBricksEndpoint,
  };
};

export type TaskToolState = ReturnType<typeof useTaskToolState>;
