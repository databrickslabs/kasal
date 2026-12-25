import React from 'react';
import { Box, Chip, Stack, Typography } from '@mui/material';
import PersonOutlineIcon from '@mui/icons-material/PersonOutline';
import { importanceColor } from '../memoryData';
import { type RecordsBrowserModel } from './useRecordsBrowser';

interface AgentFilterRowProps {
  name: string;
  count: number;
  active: boolean;
  onToggle: () => void;
}

const AgentFilterRow: React.FC<AgentFilterRowProps> = ({ name, count, active, onToggle }) => (
  <Box
    onClick={onToggle}
    sx={{
      display: 'flex',
      alignItems: 'center',
      gap: 1,
      px: 1,
      py: 0.5,
      borderRadius: 1,
      cursor: 'pointer',
      bgcolor: active ? 'action.selected' : 'transparent',
      '&:hover': { bgcolor: 'action.hover' },
    }}
  >
    <PersonOutlineIcon sx={{ fontSize: 14, color: active ? 'primary.main' : 'text.secondary' }} />
    <Typography
      variant="caption"
      sx={{
        flex: 1,
        fontFamily: 'monospace',
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        whiteSpace: 'nowrap',
        fontWeight: active ? 600 : 400,
      }}
    >
      {name}
    </Typography>
    <Typography variant="caption" color="text.secondary">
      {count}
    </Typography>
  </Box>
);

/** Agents that wrote records in the scope; clicking one narrows the list to it. */
export const AgentFilterList: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <>
    <Typography
      variant="caption"
      color="text.secondary"
      sx={{ display: 'block', mt: 2, mb: 0.5 }}
    >
      Agents ({browser.derived.agentStats.length})
    </Typography>
    <Stack spacing={0.25}>
      {browser.derived.agentStats.length === 0 && (
        <Typography variant="caption" color="text.secondary" sx={{ fontStyle: 'italic' }}>
          none yet
        </Typography>
      )}
      {browser.derived.agentStats.map((agent) => (
        <AgentFilterRow
          key={agent.name}
          name={agent.name}
          count={agent.count}
          active={browser.filters.selectedAgents.has(agent.name)}
          onToggle={() => browser.toggleAgent(agent.name)}
        />
      ))}
    </Stack>
  </>
);

/** The fifteen most frequent concepts, as pinnable chips. */
export const ConceptFilterList: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <>
    <Typography
      variant="caption"
      color="text.secondary"
      sx={{ display: 'block', mt: 2, mb: 0.5 }}
    >
      Top concepts
    </Typography>
    <Stack direction="row" flexWrap="wrap" spacing={0.5} useFlexGap>
      {browser.derived.categoryStats.slice(0, 15).map((cat) => {
        const active = browser.filters.selectedCategories.has(cat.key);
        return (
          <Chip
            key={cat.key}
            size="small"
            label={`${cat.label} · ${cat.count}`}
            variant={active ? 'filled' : 'outlined'}
            color={active ? 'primary' : 'default'}
            onClick={() => browser.toggleCategory(cat.key)}
            sx={{ fontSize: 11, borderColor: importanceColor(cat.avgImportance) }}
          />
        );
      })}
    </Stack>
  </>
);
