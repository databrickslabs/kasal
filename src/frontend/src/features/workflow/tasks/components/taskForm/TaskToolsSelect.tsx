/**
 * The task's Tools multi-select.
 */
import React from 'react';
import { Box, FormControl, InputLabel, MenuItem, Select, Typography, type SelectChangeEvent } from '@mui/material';
import { SelectedToolChip, ToolOptionLabel } from '../../../shared/entityForm/ToolPickerParts';
import { findSelectedTool, matchesToolIdOrTitle } from '../../../shared/entityForm/toolConfigModel';
import type { TaskFormTool } from './taskFormModel';

interface TaskToolsSelectProps {
  tools: TaskFormTool[];
  selectedTools: string[];
  onToolsChange: (event: SelectChangeEvent<string[]>) => void;
}

// The Select reads each option's value, so these stay MenuItems, not a wrapper.
const toolOptions = (tools: TaskFormTool[]) => {
  if (!tools || tools.length === 0) {
    return (
      <MenuItem disabled>
        <Typography variant="body2" color="text.secondary">
          No tools available
        </Typography>
      </MenuItem>
    );
  }
  return tools
    .filter(tool => tool.enabled !== false)
    .map((tool) => (
      <MenuItem key={tool.id} value={tool.id.toString()}>
        <ToolOptionLabel tool={tool} />
      </MenuItem>
    ));
};

export const TaskToolsSelect: React.FC<TaskToolsSelectProps> = ({ tools, selectedTools, onToolsChange }) => {
  const removeTool = (toolId: string) => {
    const newTools = selectedTools.filter(id => String(id) !== String(toolId));
    onToolsChange({ target: { value: newTools } } as SelectChangeEvent<string[]>);
  };

  return (
    <FormControl fullWidth>
      <InputLabel id="tools-label">Tools</InputLabel>
      <Select
        labelId="tools-label"
        multiple
        value={selectedTools.map(String)}
        onChange={onToolsChange}
        label="Tools"
        renderValue={(selected) => (
          <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5 }}>
            {(selected as string[]).map((toolId) => {
              // Try to find tool by comparing both string and number forms,
              // and by title for backward compatibility
              const tool = findSelectedTool(tools, toolId, matchesToolIdOrTitle);
              return (
                <SelectedToolChip
                  key={toolId}
                  label={tool ? tool.title : `Tool ${toolId}`}
                  onDelete={() => removeTool(toolId)}
                />
              );
            })}
          </Box>
        )}
      >
        {toolOptions(tools)}
      </Select>
    </FormControl>
  );
};
