/**
 * Pieces of the Tools multi-select both forms render: the chip for a selected
 * tool and the label of a tool in the dropdown.
 */
import React from 'react';
import { Box, Chip, Typography } from '@mui/material';
import DeleteIcon from '@mui/icons-material/Delete';
import type { FormTool } from './toolConfigModel';

interface SelectedToolChipProps {
  label: string;
  onDelete: () => void;
}

export const SelectedToolChip: React.FC<SelectedToolChipProps> = ({ label, onDelete }) => (
  <Chip
    label={label}
    size="small"
    onDelete={onDelete}
    onMouseDown={(event: React.MouseEvent) => {
      event.stopPropagation(); // Prevent dropdown from opening when clicking delete icon
    }}
    deleteIcon={
      <DeleteIcon
        fontSize="small"
        sx={{ fontSize: '16px !important' }}
      />
    }
  />
);

/** A tool's title and description, as a dropdown option shows them. */
export const ToolOptionLabel: React.FC<{ tool: FormTool }> = ({ tool }) => (
  <Box sx={{ display: 'flex', flexDirection: 'column' }}>
    <Typography>{tool.title}</Typography>
    <Typography variant="caption" color="text.secondary">
      {tool.description}
    </Typography>
  </Box>
);
