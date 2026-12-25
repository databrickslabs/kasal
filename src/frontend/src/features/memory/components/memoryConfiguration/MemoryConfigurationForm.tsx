import React from 'react';
import { Alert, Box, Collapse, FormControlLabel, Paper, Radio, RadioGroup } from '@mui/material';
import { Memory as MemoryIcon, Storage as StorageIcon } from '@mui/icons-material';
import { MemoryRecordsBrowser } from '../MemoryRecordsBrowser';
import type { MemoryConfigurationState } from './useMemoryConfiguration';
import type { MemoryMode } from './types';
import { MemoryConfigHeader } from './MemoryConfigurationFrame';
import { LakebasePanel } from './LakebasePanel';
import { LocalMemoryPanel } from './LocalMemoryPanel';

const ModeSelector: React.FC<{
  mode: MemoryMode;
  onChange: React.ChangeEventHandler<HTMLInputElement>;
}> = ({ mode, onChange }) => (
  <RadioGroup value={mode} onChange={onChange} row sx={{ mb: 2 }}>
    <FormControlLabel
      value="lakebase"
      control={<Radio size="small" />}
      label={
        <Box sx={{ display: 'flex', alignItems: 'center' }}>
          <StorageIcon sx={{ fontSize: 18, mr: 0.5 }} />
          Lakebase (pgvector)
        </Box>
      }
      sx={{ mr: 3 }}
    />
    <FormControlLabel
      value="disabled"
      control={<Radio size="small" />}
      label={
        <Box sx={{ display: 'flex', alignItems: 'center' }}>
          <MemoryIcon sx={{ fontSize: 18, mr: 0.5 }} />
          Local
        </Box>
      }
    />
  </RadioGroup>
);

/** The loaded memory configuration screen: backend mode switch and per-mode panels. */
export const MemoryConfigurationForm: React.FC<{ memory: MemoryConfigurationState }> = ({ memory }) => {
  const {
    mode,
    error,
    setError,
    savedConfig,
    memoryBrowserOpen,
    setMemoryBrowserOpen,
    lakebase,
    handleModeChange,
    handleSaveLocalMemoryConfig,
  } = memory;
  const openBrowser = () => setMemoryBrowserOpen(true);

  return (
    <Box>
      <MemoryConfigHeader />

      <Paper
        variant="outlined"
        sx={{
          p: 3,
          borderRadius: 2,
          bgcolor: 'background.paper'
        }}
      >

        {error && (
          <Alert severity="error" sx={{ mb: 2 }} onClose={() => setError('')}>
            {error}
          </Alert>
        )}

        <ModeSelector mode={mode} onChange={handleModeChange} />

        <Collapse in={mode === 'lakebase'}>
          <LakebasePanel lakebase={lakebase} onBrowseMemory={openBrowser} />
        </Collapse>

        <Collapse in={mode === 'disabled'}>
          <LocalMemoryPanel
            savedConfig={savedConfig}
            onBrowseMemory={openBrowser}
            onSaveLocal={handleSaveLocalMemoryConfig}
          />
        </Collapse>

        <MemoryRecordsBrowser
          open={memoryBrowserOpen}
          onClose={() => setMemoryBrowserOpen(false)}
        />
      </Paper>
    </Box>
  );
};
