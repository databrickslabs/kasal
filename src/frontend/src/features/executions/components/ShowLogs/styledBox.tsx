import React from 'react';
import { Box, Paper } from '@mui/material';
import { extractBoxContent, getBoxPalette, getKeyValue } from './boxContent';
import { parseAnsiString } from './parseAnsiString';

// Render box content as a styled component instead of using ASCII characters
export const renderStyledBox = (text: string): React.ReactNode => {
  const { boxColor, titleColor, titleBgColor } = getBoxPalette(text);
  const { title, lines } = extractBoxContent(text);

  return (
    <Paper
      elevation={0}
      sx={{
        border: `1px solid ${boxColor}`,
        borderRadius: '4px',
        overflow: 'hidden',
        backgroundColor: 'rgba(33, 37, 43, 0.7)',
        mb: 0.5
      }}
    >
      {title && (
        <Box
          sx={{
            backgroundColor: titleBgColor,
            color: titleColor,
            fontWeight: 'bold',
            px: 1.5,
            py: 0.5,
            borderBottom: `1px solid ${boxColor}`,
            fontSize: '0.9rem'
          }}
        >
          {parseAnsiString(title)}
        </Box>
      )}
      <Box sx={{ p: 1.5 }}>
        {lines.map((line, i) => {
          const keyValue = getKeyValue(line);
          if (keyValue) {
            return (
              <Box key={i} sx={{ display: 'flex', mb: 0.25 }}>
                <Box sx={{ color: '#e0e0e0', minWidth: '100px' }}>{keyValue.key}:</Box>
                <Box sx={{ color: boxColor, fontWeight: 'bold', ml: 1 }}>
                  {parseAnsiString(keyValue.value)}
                </Box>
              </Box>
            );
          }
          return (
            <Box
              key={i}
              sx={{
                color: 'white',
                mb: 0.25,
                fontSize: '0.85rem',
                lineHeight: '1.2'
              }}
            >
              {parseAnsiString(line)}
            </Box>
          );
        })}
      </Box>
    </Paper>
  );
};
