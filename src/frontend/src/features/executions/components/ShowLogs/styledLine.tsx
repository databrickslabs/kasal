import React from 'react';
import { parseAnsiString } from './parseAnsiString';
import { TREE_CHAR_PATTERN } from './treeChars';

interface LabelledMarker {
  marker: string;
  pattern: RegExp;
  label: string;
  valueColor: string;
  // Colour for the whole line when the marker is present but the value pattern does not match.
  // Without it the line falls through to the later rules.
  fallbackColor?: string;
}

// Checked in order; the first marker present in the line decides the styling.
const LABELLED_MARKERS: LabelledMarker[] = [
  { marker: 'Agent:', pattern: /Agent:\s+(.+)$/, label: 'Agent: ', valueColor: '#4caf50', fallbackColor: '#66bb6a' },
  { marker: 'Task:', pattern: /Task:\s+(.+)$/, label: 'Task: ', valueColor: '#ffab40', fallbackColor: '#ffab40' },
  { marker: 'Status:', pattern: /Status:\s+(.+)$/, label: 'Status: ', valueColor: '#ba68c8', fallbackColor: '#ba68c8' },
  { marker: 'Assigned to:', pattern: /Assigned to:\s+(.+)$/, label: 'Assigned to: ', valueColor: '#4caf50' },
];

// Returns the styled node for a labelled line, or null when it should fall through
const renderLabelledLine = (text: string): React.ReactNode | null => {
  for (const entry of LABELLED_MARKERS) {
    if (!text.includes(entry.marker)) continue;

    const match = text.match(entry.pattern);
    if (match) {
      return (
        <>
          <span>{entry.label}</span>
          <span style={{ color: entry.valueColor, fontWeight: 'bold' }}>{match[1]}</span>
        </>
      );
    }
    if (entry.fallbackColor) {
      return <span style={{ color: entry.fallbackColor, fontWeight: 'bold' }}>{text}</span>;
    }
  }
  return null;
};

// Style a single line by the markers it contains
export const renderStyledLogLine = (line: string): React.ReactNode => {
  // Clean any tree characters from this line with a more comprehensive regex
  const text = line.replace(TREE_CHAR_PATTERN, ' ').replace(/\s{2,}/g, ' ');

  // If the text contains ANSI color codes, parse them
  if (text.match(/\[\d+(?:;\d+)*m/) || text.includes('[0m')) {
    return parseAnsiString(text);
  }

  // Format specific patterns
  if (text.includes('❌')) {
    return <span style={{ color: '#ff5252', fontWeight: 'bold' }}>{text}</span>;
  }

  if (text.includes('🚀')) {
    return <span style={{ color: '#42a5f5', fontWeight: 'bold' }}>{text}</span>;
  }

  const labelled = renderLabelledLine(text);
  if (labelled !== null) {
    return labelled;
  }

  // Format HTTP requests for API logs
  if (text.match(/HTTP Request:/)) {
    return <span style={{ color: '#7986cb' }}>{text}</span>;
  }

  // Apply syntax highlighting for sections with numbered lists and headlines
  if (text.match(/^\d+\.\s+\*\*.+\*\*/)) {
    return <span style={{ color: '#81c784', fontWeight: 'bold' }}>{text}</span>;
  }

  return <span>{text}</span>;
};
