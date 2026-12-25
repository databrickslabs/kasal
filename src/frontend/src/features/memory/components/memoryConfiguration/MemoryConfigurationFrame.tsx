import React from 'react';
import { Box, CircularProgress, Paper, Typography } from '@mui/material';
import { Memory as MemoryIcon } from '@mui/icons-material';

/** Title row shared by the loading and loaded states. */
export const MemoryConfigHeader: React.FC = () => (
  <Box sx={{
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'space-between',
    mb: 3
  }}>
    <Box data-settings-page-title sx={{ display: 'flex', alignItems: 'center' }}>
      <MemoryIcon sx={{ mr: 1.5, color: 'primary.main', fontSize: '1.4rem' }} />
      <Typography variant="h6">
        Memory Configuration
      </Typography>
    </Box>
  </Box>
);

/** Shown while the initial memory configuration is being fetched. */
export const MemoryConfigLoading: React.FC = () => (
  <Box>
    <MemoryConfigHeader />

    <Paper
      variant="outlined"
      sx={{
        p: 3,
        borderRadius: 2,
        bgcolor: 'background.paper',
        display: 'flex',
        justifyContent: 'center',
        alignItems: 'center',
        minHeight: 200
      }}
    >
      <Box sx={{ textAlign: 'center' }}>
        <CircularProgress size={40} sx={{ mb: 2 }} />
        <Typography variant="body2" color="text.secondary">
          Loading memory configuration...
        </Typography>
      </Box>
    </Paper>
  </Box>
);
