import React from 'react';
import { Box, Typography } from '@mui/material';

const SectionHeader: React.FC<{ title: string; hint?: string }> = ({ title, hint }) => (
  <Box sx={{ mt: 3, mb: 1 }}>
    <Typography
      variant="subtitle2"
      sx={{ fontWeight: 600, color: 'text.secondary', lineHeight: 1.5 }}
    >
      {title}
    </Typography>
    {hint && (
      <Typography variant="caption" color="text.secondary" display="block">
        {hint}
      </Typography>
    )}
  </Box>
);

export default SectionHeader;
