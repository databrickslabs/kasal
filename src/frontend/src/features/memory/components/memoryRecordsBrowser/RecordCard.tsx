import React from 'react';
import { Box, IconButton, Paper, Stack, Tooltip, Typography } from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import StarIcon from '@mui/icons-material/Star';
import { MemoryRecordMarkdown } from '../MemoryRecordMarkdown';
import { type MemoryRecord, importanceColor } from '../memoryData';
import { recordCardFacts } from './recordsBrowserModel';
import { RecordCardDetails, RecordCardMeta, RecordCategoryChips } from './RecordCardSections';

interface RecordCardProps {
  record: MemoryRecord;
  expanded: boolean;
  onToggleExpanded: () => void;
  onToggleCategory: (key: string) => void;
  activeCategories: Set<string>;
}

const ImportanceBadge: React.FC<{ value: number }> = ({ value }) => (
  <Box sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.5 }}>
    <StarIcon sx={{ fontSize: 14, color: importanceColor(value) }} />
    <Typography
      variant="caption"
      sx={{ fontWeight: 600, color: importanceColor(value), minWidth: 26 }}
    >
      {value.toFixed(2)}
    </Typography>
  </Box>
);

const RecordExpander: React.FC<{ expanded: boolean; onToggleExpanded: () => void }> = ({
  expanded,
  onToggleExpanded,
}) => (
  <Tooltip title={expanded ? 'Collapse' : 'Expand'}>
    <IconButton
      size="small"
      onClick={onToggleExpanded}
      sx={{
        transform: expanded ? 'rotate(180deg)' : 'none',
        transition: 'transform 150ms ease',
      }}
    >
      <ExpandMoreIcon fontSize="small" />
    </IconButton>
  </Tooltip>
);

/** One memory record: body, concept chips, provenance row and the expandable details. */
export const RecordCard: React.FC<RecordCardProps> = ({
  record,
  expanded,
  onToggleExpanded,
  onToggleCategory,
  activeCategories,
}) => {
  const { agent, crew, subScope } = recordCardFacts(record);

  return (
    <Paper
      variant="outlined"
      sx={{
        px: 2,
        py: 1.5,
        borderRadius: 2,
        borderLeftWidth: 4,
        borderLeftColor: importanceColor(record.importance),
        transition: 'box-shadow 120ms ease',
        '&:hover': { boxShadow: 2 },
      }}
    >
      <Stack direction="row" spacing={2} alignItems="flex-start">
        <Box sx={{ flex: 1, minWidth: 0 }}>
          <Box sx={{ mb: 1 }}>
            <MemoryRecordMarkdown content={record.content} expanded={expanded} />
          </Box>
          <RecordCategoryChips
            record={record}
            activeCategories={activeCategories}
            onToggleCategory={onToggleCategory}
          />
          <RecordCardMeta agent={agent} crew={crew} createdAt={record.created_at} />
          <RecordCardDetails
            expanded={expanded}
            record={record}
            crew={crew}
            subScope={subScope}
          />
        </Box>

        <Stack spacing={0.5} alignItems="flex-end" sx={{ minWidth: 48 }}>
          <ImportanceBadge value={record.importance} />
          <RecordExpander expanded={expanded} onToggleExpanded={onToggleExpanded} />
        </Stack>
      </Stack>
    </Paper>
  );
};
