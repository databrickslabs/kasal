import React from 'react';
import { Alert, Box, Button, Chip, Typography } from '@mui/material';
import { CheckCircle as CheckCircleIcon, Save as SaveIcon, Storage as StorageIcon } from '@mui/icons-material';
import { MemoryTuningPanel } from '../MemoryTuningPanel';
import type { SavedConfigInfo } from '../../../../types/config/memoryBackend';

/** Local (disabled-mode) memory panel: browse, tuning and saving the local backend config. */
export const LocalMemoryPanel: React.FC<{
  savedConfig: SavedConfigInfo | null;
  onBrowseMemory: () => void;
  onSaveLocal: () => void;
}> = ({ savedConfig, onBrowseMemory, onSaveLocal }) => (
  <>
    <Alert
      severity="info"
      sx={{ mt: 2 }}
      action={
        <Button
          color="inherit"
          size="small"
          startIcon={<StorageIcon />}
          onClick={onBrowseMemory}
        >
          Browse Memory
        </Button>
      }
    >
      Store memory locally in Kasal, separately for each teamspace.
      No external database is required. Browse saved memories or adjust
      how agents recall them below.
    </Alert>

    {/* Memory tuning (recall weights, memory LLM) applies to local
        memory too — but only once saved as an ACTIVE config, which is what the
        Save button below does (it creates/updates the local backend config). */}
    <MemoryTuningPanel />

    <Box
      sx={{
        mt: 2,
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        gap: 2,
        flexWrap: 'wrap',
      }}
    >
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
        {savedConfig?.backend_id && (
          <Chip
            icon={<CheckCircleIcon />}
            label="Saved"
            color="success"
            size="small"
            variant="outlined"
          />
        )}
        <Typography variant="caption" color="text.secondary">
          {savedConfig?.backend_id
            ? 'Saved — this tuning applies to every local crew run in the teamspace.'
            : 'Not saved yet. Save to apply this tuning (memory LLM, recall speed) to local crew runs.'}
        </Typography>
      </Box>
      <Button
        variant="contained"
        startIcon={<SaveIcon />}
        onClick={onSaveLocal}
      >
        Save Local Memory Settings
      </Button>
    </Box>
  </>
);
