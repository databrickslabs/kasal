import React from 'react';
import { Box, Chip, Collapse, Divider, Stack, Tooltip, Typography } from '@mui/material';
import PersonOutlineIcon from '@mui/icons-material/PersonOutline';
import {
  type MemoryRecord,
  formatRelative,
  normalizeCategory,
} from '../memoryData';

interface RecordCategoryChipsProps {
  record: MemoryRecord;
  activeCategories: Set<string>;
  onToggleCategory: (key: string) => void;
}

export const RecordCategoryChips: React.FC<RecordCategoryChipsProps> = ({
  record,
  activeCategories,
  onToggleCategory,
}) => (
  <Stack
    direction="row"
    spacing={0.5}
    alignItems="center"
    flexWrap="wrap"
    useFlexGap
    sx={{ mb: 0.75 }}
  >
    {(record.categories || []).map((cat) => {
      const key = normalizeCategory(cat);
      const active = activeCategories.has(key);
      return (
        <Chip
          key={`${record.id}-${cat}`}
          label={cat}
          size="small"
          variant={active ? 'filled' : 'outlined'}
          color={active ? 'primary' : 'default'}
          onClick={() => onToggleCategory(key)}
          sx={{ fontSize: 11 }}
        />
      );
    })}
  </Stack>
);

interface RecordCardMetaProps {
  agent: string;
  crew: string | null;
  createdAt: string | null;
}

export const RecordCardMeta: React.FC<RecordCardMetaProps> = ({ agent, crew, createdAt }) => (
  <Stack
    direction="row"
    spacing={1.5}
    alignItems="center"
    flexWrap="wrap"
    useFlexGap
    sx={{ color: 'text.secondary', rowGap: 0.5 }}
  >
    <Tooltip title={agent}>
      <Stack
        direction="row"
        spacing={0.5}
        alignItems="center"
        sx={{ minWidth: 0, maxWidth: '100%' }}
      >
        <PersonOutlineIcon sx={{ fontSize: 14, flexShrink: 0 }} />
        <Typography
          variant="caption"
          sx={{
            fontFamily: 'monospace',
            overflow: 'hidden',
            textOverflow: 'ellipsis',
            whiteSpace: 'nowrap',
            maxWidth: 220,
          }}
        >
          {agent}
        </Typography>
      </Stack>
    </Tooltip>
    <Divider orientation="vertical" flexItem sx={{ my: 0.5 }} />
    <Tooltip title={createdAt || ''}>
      <Typography variant="caption">{formatRelative(createdAt)}</Typography>
    </Tooltip>
    {crew && (
      <>
        <Divider orientation="vertical" flexItem sx={{ my: 0.5 }} />
        <Typography variant="caption" sx={{ fontFamily: 'monospace', opacity: 0.7 }}>
          crew:{crew.slice(0, 8)}
        </Typography>
      </>
    )}
  </Stack>
);

const RecordScopeDetails: React.FC<{ subScope: string; crew: string | null }> = ({
  subScope,
  crew,
}) => (
  <>
    {subScope && (
      <>
        <Typography variant="caption" sx={{ fontWeight: 600 }}>Scope</Typography>
        <Typography
          variant="caption"
          sx={{
            fontFamily: 'monospace',
            wordBreak: 'break-all',
            color: 'text.primary',
          }}
        >
          {subScope}
        </Typography>
      </>
    )}
    {crew && (
      <>
        <Typography variant="caption" sx={{ fontWeight: 600 }}>Crew</Typography>
        <Typography
          variant="caption"
          sx={{ fontFamily: 'monospace', wordBreak: 'break-all', color: 'text.primary' }}
        >
          {crew}
        </Typography>
      </>
    )}
  </>
);

const RecordMetaDetails: React.FC<{ record: MemoryRecord }> = ({ record }) => (
  <>
    {record.created_at && (
      <>
        <Typography variant="caption" sx={{ fontWeight: 600 }}>Created</Typography>
        <Typography variant="caption" sx={{ color: 'text.primary' }}>
          {new Date(record.created_at).toLocaleString()}
        </Typography>
      </>
    )}
    <Typography variant="caption" sx={{ fontWeight: 600 }}>Importance</Typography>
    <Typography variant="caption" sx={{ color: 'text.primary' }}>
      {record.importance.toFixed(2)}
    </Typography>
    {record.id && (
      <>
        <Typography variant="caption" sx={{ fontWeight: 600 }}>Record ID</Typography>
        <Typography
          variant="caption"
          sx={{ fontFamily: 'monospace', wordBreak: 'break-all', color: 'text.primary' }}
        >
          {record.id}
        </Typography>
      </>
    )}
  </>
);

interface RecordCardDetailsProps {
  expanded: boolean;
  record: MemoryRecord;
  crew: string | null;
  subScope: string;
}

export const RecordCardDetails: React.FC<RecordCardDetailsProps> = ({
  expanded,
  record,
  crew,
  subScope,
}) => (
  <Collapse in={expanded} unmountOnExit>
    <Box
      sx={{
        mt: 1.25,
        pt: 1.25,
        borderTop: '1px dashed',
        borderColor: 'divider',
        display: 'grid',
        gridTemplateColumns: 'auto 1fr',
        columnGap: 1.5,
        rowGap: 0.5,
        fontSize: 12,
        color: 'text.secondary',
      }}
    >
      <RecordScopeDetails subScope={subScope} crew={crew} />
      <RecordMetaDetails record={record} />
    </Box>
  </Collapse>
);
