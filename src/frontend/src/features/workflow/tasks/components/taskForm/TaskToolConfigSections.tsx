/**
 * The config sections of the task's selected tools, and its MCP servers.
 */
import React from 'react';
import type { Agent } from '../../../../../types/workflow/agent';
import type { PerplexityConfig, SerperConfig } from '../../../../../types/workflow/config';
import type { RemoteAgentToolConfig } from '../../../../tools/components/configuration/RemoteAgentConfigSelector';
import { GenieSpaceSection } from '../../../shared/entityForm/GenieSpaceSection';
import { McpServersSection } from '../../../shared/entityForm/McpServersSection';
import { PerplexitySection, RemoteAgentSection, SerperSection } from '../../../shared/entityForm/SearchToolConfigSections';
import { openSelectedGenieSpace } from '../../../shared/entityForm/openGenieSpace';
import { AgentBricksEndpointSection } from './AgentBricksEndpointSection';
import { TaskBIToolConfigPanels } from './TaskBIToolConfigPanels';
import type { TaskToolState } from './hooks/useTaskToolState';

interface TaskToolConfigSectionsProps {
  toolState: TaskToolState;
  agent?: Agent;
  /** Wins over the configured workspace URL when opening a Genie space. */
  workspaceUrlFromBackend: string;
}

export const TaskToolConfigSections: React.FC<TaskToolConfigSectionsProps> = ({ toolState, agent, workspaceUrlFromBackend }) => {
  const { isToolSelected, toolConfigs, setToolConfig, genie, agentBricks, mcp } = toolState;
  return (
    <>
      {/* Genie Space Display - Show only when GenieTool is selected */}
      {isToolSelected('GenieTool') && (
        <GenieSpaceSection
          space={genie.selectedGenieSpace}
          onOpen={(event) => openSelectedGenieSpace(event, genie.selectedGenieSpace, workspaceUrlFromBackend)}
          onRemove={genie.removeGenieSpace}
          onSelect={genie.selectGenieSpace}
          required
          missing={toolState.isGenieSpaceMissing}
        />
      )}

      {/* AgentBricks Endpoint Display - Show only when AgentBricksTool is selected */}
      {isToolSelected('AgentBricksTool') && (
        <AgentBricksEndpointSection
          endpoint={agentBricks.selectedAgentBricksEndpoint}
          onSelect={agentBricks.selectAgentBricksEndpoint}
          onRemove={agentBricks.removeAgentBricksEndpoint}
          missing={toolState.isAgentBricksEndpointMissing}
        />
      )}

      {/* Perplexity Configuration - Show only when PerplexityTool is selected */}
      {isToolSelected('PerplexityTool') && (
        <PerplexitySection
          value={(toolConfigs['PerplexityTool'] || {}) as PerplexityConfig}
          onChange={(config) => setToolConfig('PerplexityTool', config)}
          subject="task"
        />
      )}

      {/* Serper Configuration - Show only when SerperDevTool is selected */}
      {isToolSelected('SerperDevTool') && (
        <SerperSection
          value={(toolConfigs['SerperDevTool'] || {}) as SerperConfig}
          onChange={(config) => setToolConfig('SerperDevTool', config)}
          subject="task"
        />
      )}

      {toolState.isRemoteAgentSelected && (
        <RemoteAgentSection
          value={(toolConfigs['Remote Agent'] as RemoteAgentToolConfig) || {}}
          onChange={(config) => setToolConfig('Remote Agent', config)}
        />
      )}

      <TaskBIToolConfigPanels toolState={toolState} agent={agent} />

      {/* MCP Server Configuration - Always show as it's independent of regular tools */}
      <McpServersSection
        servers={mcp.selectedMcpServers}
        onRemove={mcp.removeMcpServer}
        onChange={mcp.changeMcpServers}
        subject="task"
      />
    </>
  );
};
