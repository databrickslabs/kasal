import React from 'react';
import { Box, Link } from '@mui/material';
import OpenInNewIcon from '@mui/icons-material/OpenInNew';

const URL_PATTERN = /(https?:\/\/[^\s]+)/g;

/** Plain text with http(s) URLs turned into external links. */
export function renderWithLinks(text: string): React.ReactNode[] {
  const parts = text.split(URL_PATTERN);
  return parts.map((part, index) => {
    if (part.match(URL_PATTERN)) {
      return (
        <Box
          key={index}
          sx={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: 0.5
          }}
        >
          <Link
            href={part}
            target="_blank"
            rel="noopener noreferrer"
            sx={{
              display: 'inline-flex',
              alignItems: 'center',
              gap: 0.5,
              color: 'primary.main',
              textDecoration: 'none',
              '&:hover': {
                textDecoration: 'underline'
              }
            }}
          >
            {part}
            <OpenInNewIcon sx={{ fontSize: 16 }} />
          </Link>
        </Box>
      );
    }
    return part;
  });
}
