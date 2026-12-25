/**
 * The serving endpoint an AgentBricksTool calls: a chip once one is picked,
 * the endpoint picker until then.
 */
import React from 'react';
import { Box, Chip, Typography } from '@mui/material';
import DeleteIcon from '@mui/icons-material/Delete';
import { AgentBricksEndpointSelector } from '../../../../tools/components/configuration/AgentBricksEndpointSelector';
import type { AgentBricksEndpoint } from './taskFormModel';

interface AgentBricksEndpointSectionProps {
  endpoint: AgentBricksEndpoint | null;
  onSelect: (endpoint: AgentBricksEndpoint) => void;
  onRemove: () => void;
  missing: boolean;
}

export const AgentBricksEndpointSection: React.FC<AgentBricksEndpointSectionProps> = ({
  endpoint, onSelect, onRemove, missing,
}) => (
  <Box sx={{ mt: 2 }}>
    <Typography variant="subtitle2" sx={{ mb: 1 }}>AgentBricks Endpoint</Typography>
    {endpoint ? (
      <Chip
        label={endpoint.name}
        size="medium"
        color="primary"
        variant="outlined"
        onDelete={onRemove}
        deleteIcon={<DeleteIcon fontSize="small" />}
      />
    ) : (
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
        <AgentBricksEndpointSelector
          value=""
          onChange={(value, endpointName) => {
            if (value) {
              onSelect({ id: value as string, name: endpointName || (value as string) });
            }
          }}
          label=""
          placeholder="Select an AgentBricks endpoint..."
          required
          error={missing}
          helperText={missing ? 'AgentBricks Endpoint is required when AgentBricksTool is selected' : ''}
          fullWidth
        />
      </Box>
    )}
  </Box>
);
