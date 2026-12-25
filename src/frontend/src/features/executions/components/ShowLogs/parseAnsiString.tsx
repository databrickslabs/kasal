import React from 'react';

// Map ANSI color codes to CSS colors
const ansiColorMap: Record<string, string> = {
  '30': '#000000', // Black
  '31': '#ff5252', // Red
  '32': '#4caf50', // Green
  '33': '#ffeb3b', // Yellow
  '34': '#2196f3', // Blue
  '35': '#e040fb', // Magenta
  '36': '#00bcd4', // Cyan
  '37': '#e0e0e0', // White
  '90': '#9e9e9e', // Bright Black (Gray)
  '91': '#ff8a80', // Bright Red
  '92': '#b9f6ca', // Bright Green
  '93': '#ffff8d', // Bright Yellow
  '94': '#82b1ff', // Bright Blue
  '95': '#ea80fc', // Bright Magenta
  '96': '#84ffff', // Bright Cyan
  '97': '#ffffff', // Bright White
};

// Handle ANSI escape sequences
export const parseAnsiString = (text: string): React.ReactNode => {
  if (!text || !text.includes('[')) return text;

  // Split by ANSI escape sequences
  const parts = text.split(/(\[\d+(?:;\d+)*m|\[0m)/);
  if (parts.length <= 1) return text;

  let activeColor = '';
  let isBold = false;

  return (
    <>
      {parts.map((part, index) => {
        // If this is an escape sequence, update state and return null
        if (part.match(/\[\d+(?:;\d+)*m/)) {
          // Check for reset
          if (part === '[0m') {
            activeColor = '';
            isBold = false;
            return null;
          }

          // Extract the numbers from the sequence
          const codes = part.match(/\[(\d+(?:;\d+)*)m/)?.[1].split(';') || [];

          codes.forEach(code => {
            // Handle color codes
            if (ansiColorMap[code]) {
              activeColor = ansiColorMap[code];
            }
            // Handle bold
            else if (code === '1') {
              isBold = true;
            }
          });

          return null;
        }

        // Render actual content with current styling
        return part ? (
          <span
            key={index}
            style={{
              color: activeColor || undefined,
              fontWeight: isBold ? 'bold' : undefined,
            }}
          >
            {part}
          </span>
        ) : null;
      })}
    </>
  );
};
