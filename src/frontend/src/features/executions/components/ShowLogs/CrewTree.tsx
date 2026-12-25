import React from 'react';
import { Box } from '@mui/material';
import { CrewTreeLine, parseCrewTreeLines } from './crewTreeParse';

const ENTITY_STYLE: Record<'crew' | 'task' | 'agent', { color: string, label: string }> = {
  crew: { color: '#42a5f5', label: 'Crew' },
  task: { color: '#ffab40', label: 'Task' },
  agent: { color: '#4caf50', label: 'Agent' },
};

// Status colour from the status value
const statusColorFor = (value: string): string => {
  if (value.includes('✅ Completed')) return '#66bb6a'; // Green
  if (value.includes('❌')) return '#ff5252'; // Red
  if (value.includes('Executing')) return '#ffab40'; // Orange
  return '#ba68c8'; // Default purple
};

const renderEntityLine = (item: { type: 'crew' | 'task' | 'agent', icon: string, content: string }, index: number) => {
  const { color, label } = ENTITY_STYLE[item.type];
  return (
    <Box
      key={index}
      sx={{
        display: 'flex',
        alignItems: 'center',
        py: 0.25,
        color,
        fontWeight: 'bold',
      }}
    >
      <span style={{ marginRight: '4px' }}>{item.icon}</span>
      <span>{`${label}: `}{item.content}</span>
    </Box>
  );
};

// Render one parsed tree line; the tree uses a single vertical bar, so no indentation levels
const renderCrewTreeLine = (item: CrewTreeLine, index: number): React.ReactNode => {
  switch (item.type) {
    case 'crew':
    case 'task':
    case 'agent':
      return renderEntityLine(item, index);

    case 'assigned':
      return (
        <Box key={index} sx={{ display: 'flex', py: 0.25 }}>
          <span style={{ color: '#e0e0e0', minWidth: '100px' }}>Assigned to:</span>
          <span style={{ color: '#4caf50', fontWeight: 'bold', marginLeft: '4px' }}>{item.value}</span>
        </Box>
      );

    case 'status':
      return (
        <Box key={index} sx={{ display: 'flex', py: 0.25 }}>
          <span style={{ color: '#e0e0e0', minWidth: '100px' }}>Status:</span>
          <span style={{ color: statusColorFor(item.value), fontWeight: 'bold', marginLeft: '4px' }}>{item.value}</span>
        </Box>
      );

    default:
      return (
        <Box key={index} sx={{ py: 0.25, color: '#e0e0e0' }}>
          {item.content}
        </Box>
      );
  }
};

// Render the crew tree with only one vertical bar
export const renderCrewTree = (content: string): React.ReactNode => {
  const lines = parseCrewTreeLines(content);
  if (!lines) return null;

  return (
    <Box sx={{
      fontFamily: 'monospace',
      my: 0.5,
      pl: 1.5,
      pt: 0.5,
      pb: 0.25,
      borderLeft: '2px solid #42a5f5',
      backgroundColor: 'rgba(66, 165, 245, 0.05)',
      borderRadius: '4px',
      fontSize: '0.85rem',
    }}>
      {lines.map((item, index) => renderCrewTreeLine(item, index))}
    </Box>
  );
};
