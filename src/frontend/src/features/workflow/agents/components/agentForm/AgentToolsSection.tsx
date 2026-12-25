/**
 * The agent's tools: the Tools multi-select, the config sections of the
 * selected tools that need one, and the MCP servers.
 */
import React from 'react';
import { Box, FormControl, InputLabel, MenuItem, Select, type SelectChangeEvent } from '@mui/material';
import type { Tool } from '../../../../../types/workflow/agent';
import { SelectedToolChip, ToolOptionLabel } from '../../../shared/entityForm/ToolPickerParts';
import { GenieSpaceSection } from '../../../shared/entityForm/GenieSpaceSection';
import { McpServersSection } from '../../../shared/entityForm/McpServersSection';
import { PerplexitySection, RemoteAgentSection, SerperSection } from '../../../shared/entityForm/SearchToolConfigSections';
import { openSelectedGenieSpace } from '../../../shared/entityForm/openGenieSpace';
import { findSelectedTool, hasSelectedTool } from '../../../shared/entityForm/toolConfigModel';
import type { AgentToolSelectionState } from './hooks/useAgentFormData';
import { selectedToolLabel } from './agentFormModel';

interface AgentToolsSelectProps {
  tools: Tool[];
  selectedTools: string[];
  onToolsChange: (event: SelectChangeEvent<string[]>) => void;
  onRemoveTool: (toolId: string) => void;
}

const AgentToolsSelect: React.FC<AgentToolsSelectProps> = ({ tools, selectedTools, onToolsChange, onRemoveTool }) => (
  <FormControl fullWidth>
    <InputLabel id="tools-label">Tools</InputLabel>
    <Select
      labelId="tools-label"
      multiple
      value={selectedTools}
      onChange={onToolsChange}
      label="Tools"
      renderValue={(selected) => (
        <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5 }}>
          {(selected as string[]).map((toolId, index) => (
            // Ensure tool ID comparison works with both string and numeric IDs
            <SelectedToolChip
              key={`selected-tool-${toolId}-${index}`}
              label={selectedToolLabel(findSelectedTool(tools, toolId), toolId)}
              onDelete={() => {
                onRemoveTool(toolId);
              }}
            />
          ))}
        </Box>
      )}
    >
      {tools.map((tool) => (
        <MenuItem key={`tool-${tool.id}`} value={String(tool.id)}>
          <ToolOptionLabel tool={tool} />
        </MenuItem>
      ))}
    </Select>
  </FormControl>
);

interface AgentToolsSectionProps extends AgentToolsSelectProps {
  toolState: AgentToolSelectionState;
}

export const AgentToolsSection: React.FC<AgentToolsSectionProps> = ({ toolState, ...selectProps }) => {
  const { tools, selectedTools } = selectProps;
  const { selections, genie, mcp } = toolState;
  const isSelected = (title: string) => hasSelectedTool(selectedTools, tools, title);

  return (
    <>
      <AgentToolsSelect {...selectProps} />

      {/* Genie Space Display - Show only when GenieTool is selected */}
      {isSelected('GenieTool') && (
        <GenieSpaceSection
          space={genie.selectedGenieSpace}
          onOpen={(event) => openSelectedGenieSpace(event, genie.selectedGenieSpace)}
          onRemove={genie.removeGenieSpace}
          onSelect={genie.selectGenieSpace}
        />
      )}

      {/* Perplexity Configuration - Show only when PerplexityTool is selected */}
      {isSelected('PerplexityTool') && (
        <PerplexitySection value={selections.perplexityConfig} onChange={toolState.changePerplexityConfig} subject="agent" />
      )}

      {/* Serper Configuration - Show only when SerperDevTool is selected */}
      {isSelected('SerperDevTool') && (
        <SerperSection value={selections.serperConfig} onChange={toolState.changeSerperConfig} subject="agent" />
      )}

      {isSelected('Remote Agent') && (
        <RemoteAgentSection value={toolState.remoteAgentConfig} onChange={toolState.changeRemoteAgentConfig} />
      )}

      {/* MCP Server Configuration - Always show as it's independent of regular tools */}
      <McpServersSection
        servers={mcp.selectedMcpServers}
        onRemove={mcp.removeMcpServer}
        onChange={mcp.changeMcpServers}
        subject="agent"
      />
    </>
  );
};
