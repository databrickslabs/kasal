/**
 * AgentForm's state: the form data, the model list it picks from, and the tool
 * selections kept beside it.
 */
import React, { useCallback, useEffect, useRef, useState } from 'react';
import { useEnabledModels } from '../../../../../../hooks/global/useEnabledModels';
import type { Models } from '../../../../../../types/config/models';
import type { AgentFormProps } from '../../../../../../types/workflow/agent';
import type { PerplexityConfig, SerperConfig } from '../../../../../../types/workflow/config';
import type { RemoteAgentToolConfig } from '../../../../../tools/components/configuration/RemoteAgentConfigSelector';
import {
  genieSpaceFromToolConfigs,
  mcpServersFromToolConfigs,
  type ToolConfigs,
} from '../../../../shared/entityForm/toolConfigModel';
import { useGenieSpaceSelection, useMcpServerSelection } from '../../../../shared/entityForm/hooks/useToolSelections';
import {
  DEFAULT_FALLBACK_MODEL,
  initialAgentFormData,
  type AgentFormData,
  type AgentFormValue,
  type AgentToolSelections,
} from '../agentFormModel';

export const useAgentFormData = (initialData: AgentFormProps['initialData']) => {
  const [formData, setFormData] = useState<AgentFormData>(() => initialAgentFormData(initialData));

  const handleInputChange = useCallback((field: keyof AgentFormData, value: AgentFormValue) => {
    setFormData((prev) => ({
      ...prev,
      [field]: value
    }));
  }, []);

  const patchFormData = useCallback((patch: Partial<AgentFormData>) => {
    setFormData(previous => ({ ...previous, ...patch }));
  }, []);

  return { formData, setFormData, handleInputChange, patchFormData };
};

/**
 * The shared live list of enabled models (store/models.ts): it updates in
 * place when an admin changes models, without reopening the form.
 */
export const useAgentModels = (setFormData: React.Dispatch<React.SetStateAction<AgentFormData>>) => {
  const { models: enabledModels, loaded: modelsLoaded, loading: loadingModels } = useEnabledModels();
  const models: Models = Object.keys(enabledModels).length > 0 ? enabledModels : DEFAULT_FALLBACK_MODEL;
  const checkedInitialModel = useRef(false);

  // Once, when the list first arrives: an agent whose model is not enabled
  // starts on the first enabled one (the form's long-standing behaviour).
  // Later list changes never rewrite the form — a saved agent's model is its
  // own configuration.
  useEffect(() => {
    if (checkedInitialModel.current || !modelsLoaded) return;
    const keys = Object.keys(enabledModels);
    if (keys.length === 0) return;
    checkedInitialModel.current = true;
    setFormData(prev => (prev.llm && !enabledModels[prev.llm] ? { ...prev, llm: keys[0] } : prev));
  }, [modelsLoaded, enabledModels, setFormData]);

  return { models, loadingModels };
};

// While editing, AgentForm keeps MCP_SERVERS as the bare server list.
const asServerList = (servers: string[]) => servers;

export const useAgentToolSelections = (initialToolConfigs: ToolConfigs | undefined) => {
  const [toolConfigs, setToolConfigs] = useState<ToolConfigs>(initialToolConfigs || {});
  const [perplexityConfig, setPerplexityConfig] = useState<PerplexityConfig>({});
  const [serperConfig, setSerperConfig] = useState<SerperConfig>({});
  const genie = useGenieSpaceSelection(setToolConfigs);
  const mcp = useMcpServerSelection(setToolConfigs, asServerList);
  const { setSelectedGenieSpace } = genie;
  const { setSelectedMcpServers } = mcp;

  // Load tool_configs and set Genie space and Perplexity config if they exist
  useEffect(() => {
    if (!initialToolConfigs) return;
    setToolConfigs(initialToolConfigs);

    const genieSpace = genieSpaceFromToolConfigs(initialToolConfigs);
    if (genieSpace) setSelectedGenieSpace(genieSpace);

    if (initialToolConfigs.PerplexityTool) setPerplexityConfig(initialToolConfigs.PerplexityTool as PerplexityConfig);
    if (initialToolConfigs.SerperDevTool) setSerperConfig(initialToolConfigs.SerperDevTool as SerperConfig);

    const mcpServers = mcpServersFromToolConfigs(initialToolConfigs);
    if (mcpServers) setSelectedMcpServers(mcpServers);
  }, [initialToolConfigs, setSelectedGenieSpace, setSelectedMcpServers]);

  // Update tool configs when configuration changes
  const changePerplexityConfig = useCallback((config: PerplexityConfig) => {
    setPerplexityConfig(config);
    setToolConfigs(prev => ({ ...prev, PerplexityTool: config }));
  }, []);

  const changeSerperConfig = useCallback((config: SerperConfig) => {
    setSerperConfig(config);
    setToolConfigs(prev => ({ ...prev, SerperDevTool: config }));
  }, []);

  const changeRemoteAgentConfig = useCallback((config: RemoteAgentToolConfig) => {
    setToolConfigs(prev => ({ ...prev, 'Remote Agent': config }));
  }, []);

  const selections: AgentToolSelections = {
    toolConfigs,
    genieSpace: genie.selectedGenieSpace,
    perplexityConfig,
    serperConfig,
    mcpServers: mcp.selectedMcpServers,
  };

  return {
    selections,
    genie,
    mcp,
    remoteAgentConfig: (toolConfigs['Remote Agent'] as RemoteAgentToolConfig) || {},
    changePerplexityConfig,
    changeSerperConfig,
    changeRemoteAgentConfig,
  };
};

export type AgentToolSelectionState = ReturnType<typeof useAgentToolSelections>;
