/**
 * The Genie space a GenieTool uses: a chip that opens the space once one is
 * picked, the space picker until then.
 */
import React from 'react';
import { Box, Chip, Tooltip, Typography } from '@mui/material';
import DeleteIcon from '@mui/icons-material/Delete';
import { GenieSpaceSelector } from '../../../tools/components/configuration/GenieSpaceSelector';
import type { GenieSpace } from './toolConfigModel';

const GENIE_CHIP_SX = {
  cursor: 'pointer',
  '&:hover': {
    backgroundColor: 'rgba(25, 118, 210, 0.08)',
  }
};

interface GenieSpaceSectionProps {
  space: GenieSpace | null;
  onOpen: (event: React.MouseEvent) => void;
  onRemove: () => void;
  onSelect: (space: GenieSpace) => void;
  /** The task form requires a space, and flags it while missing. */
  required?: boolean;
  missing?: boolean;
}

export const GenieSpaceSection: React.FC<GenieSpaceSectionProps> = ({
  space, onOpen, onRemove, onSelect, required, missing,
}) => (
  <Box sx={{ mt: 2 }}>
    <Typography variant="subtitle2" sx={{ mb: 1 }}>Genie Space</Typography>
    {space ? (
      <Tooltip title={`Space ID: ${space.id} - Click to open in Databricks`} arrow>
        <Chip
          label={space.name}
          size="medium"
          color="primary"
          variant="outlined"
          onClick={onOpen}
          onDelete={onRemove}
          deleteIcon={<DeleteIcon fontSize="small" />}
          sx={GENIE_CHIP_SX}
        />
      </Tooltip>
    ) : (
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
        <GenieSpaceSelector
          value=""
          onChange={(value, spaceName) => {
            if (value) {
              // Use the name if provided, otherwise fallback to ID
              onSelect({ id: value as string, name: spaceName || (value as string) });
            }
          }}
          label=""
          placeholder="Select a Genie space..."
          required={required}
          error={missing}
          helperText={missing ? 'Genie Space is required when GenieTool is selected' : ''}
          fullWidth
        />
      </Box>
    )}
  </Box>
);
