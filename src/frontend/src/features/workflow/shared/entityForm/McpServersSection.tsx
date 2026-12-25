/**
 * MCP server selection, shown whatever tools are picked: the selected servers
 * as removable chips above the server picker.
 */
import React from 'react';
import { Box, Chip, Typography } from '@mui/material';
import { MCPServerSelector } from '../../../tools/components/configuration/MCPServerSelector';

const SELECTED_BOX_SX = {
  mb: 2,
  p: 2,
  backgroundColor: 'rgba(25, 118, 210, 0.04)',
  borderRadius: 1,
  border: '1px solid rgba(25, 118, 210, 0.12)'
};

const SERVER_CHIP_SX = {
  '& .MuiChip-deleteIcon': {
    fontSize: '18px',
    '&:hover': {
      color: 'error.main'
    }
  },
  fontWeight: 500
};

interface SelectedMcpServersProps {
  servers: string[];
  onRemove: (server: string) => void;
}

const SelectedMcpServers: React.FC<SelectedMcpServersProps> = ({ servers, onRemove }) => (
  <Box sx={SELECTED_BOX_SX}>
    <Typography
      variant="subtitle2"
      color="primary"
      sx={{
        mb: 1,
        fontWeight: 600,
        fontSize: '0.875rem'
      }}
    >
      Selected MCP Servers ({servers.length})
    </Typography>
    <Box sx={{
      display: 'flex',
      flexWrap: 'wrap',
      gap: 1
    }}>
      {servers.map((server) => (
        <Chip
          key={server}
          label={server}
          size="medium"
          color="primary"
          variant="filled"
          onDelete={() => onRemove(server)}
          sx={SERVER_CHIP_SX}
        />
      ))}
    </Box>
  </Box>
);

interface McpServersSectionProps extends SelectedMcpServersProps {
  onChange: (servers: string | string[] | null) => void;
  /** Who gets the servers, for the picker's wording. */
  subject: 'agent' | 'task';
}

export const McpServersSection: React.FC<McpServersSectionProps> = ({ servers, onRemove, onChange, subject }) => (
  <Box sx={{ mt: 2 }}>
    {/* Show selected MCP servers visually */}
    {servers.length > 0 && <SelectedMcpServers servers={servers} onRemove={onRemove} />}

    <MCPServerSelector
      value={servers}
      onChange={onChange}
      label="MCP Servers"
      placeholder={`Select MCP servers for this ${subject}...`}
      helperText={`Choose which MCP (Model Context Protocol) servers this ${subject} should have access to`}
      multiple={true}
      fullWidth
    />
  </Box>
);
