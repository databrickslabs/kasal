/**
 * The files the task's agent has uploaded, which its knowledge search reads.
 */
import React from 'react';
import { Box, Chip, Typography } from '@mui/material';
import AttachFileIcon from '@mui/icons-material/AttachFile';
import type { KnowledgeSource } from '../../../../../types/workflow/agent';

const FILES_BOX_SX = {
  mt: 2,
  p: 2,
  backgroundColor: 'rgba(76, 175, 80, 0.04)',
  borderRadius: 1,
  border: '1px solid rgba(76, 175, 80, 0.12)'
};

export const TaskKnowledgeFiles: React.FC<{ sources: KnowledgeSource[] }> = ({ sources }) => (
  <Box sx={FILES_BOX_SX}>
    <Box sx={{ display: 'flex', alignItems: 'center', mb: 1 }}>
      <AttachFileIcon sx={{ mr: 1, color: 'success.main', fontSize: '1.2rem' }} />
      <Typography
        variant="subtitle2"
        color="success.main"
        sx={{ fontWeight: 600, fontSize: '0.875rem' }}
      >
        Knowledge Files Attached ({sources.length})
      </Typography>
    </Box>
    <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 1 }}>
      The DatabricksKnowledgeSearchTool will automatically search these files during task execution.
    </Typography>
    <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 1 }}>
      {sources.map((source, index) => (
        <Chip
          key={index}
          icon={<AttachFileIcon />}
          label={source.fileInfo?.filename || source.source}
          size="small"
          color="success"
          variant="outlined"
          sx={{ fontWeight: 500 }}
        />
      ))}
    </Box>
  </Box>
);
