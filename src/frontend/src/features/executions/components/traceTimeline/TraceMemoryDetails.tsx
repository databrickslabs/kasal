import { Box, Chip, Typography } from '@mui/material';
import StorageIcon from '@mui/icons-material/Storage';
import type { SelectedTraceEvent } from '../../../../types/execution/trace';

type ChipList = JSX.Element[];

// Chips from the event's `extra_data` block (the preferred source).
function extraDataChips(description: string, extraData: Record<string, unknown>): ChipList {
  const chips: ChipList = [];
  if (extraData.operation && !description.includes('Write') && !description.includes('Read')) {
    chips.push(<Chip key="operation" label={`Operation: ${extraData.operation as string}`} size="small" color="info" variant="outlined" />);
  }
  if (extraData.memory_type && !description.includes('(')) {
    chips.push(<Chip key="memory_type" label={`Type: ${extraData.memory_type as string}`} size="small" color="secondary" variant="outlined" />);
  }
  if (extraData.results_count !== undefined) {
    chips.push(<Chip key="results_count" label={`Results: ${extraData.results_count as number}`} size="small" color="default" variant="outlined" />);
  }
  if (extraData.query) {
    chips.push(<Chip key="query" label="Query included" size="small" color="default" variant="outlined" />);
  }
  if (extraData.backend) {
    chips.push(<Chip key="backend" label={`Backend: ${extraData.backend as string}`} size="small" color="default" variant="outlined" />);
  }
  return chips;
}

// Fallback chips read straight off the output object when extra_data gave none.
function outputFieldChips(description: string, outputObj: Record<string, unknown>): ChipList {
  const chips: ChipList = [];
  if ('operation' in outputObj && !description.includes('Write') && !description.includes('Read')) {
    chips.push(<Chip key="operation" label={`Operation: ${outputObj.operation as string}`} size="small" color="info" variant="outlined" />);
  }
  if ('memory_type' in outputObj && !description.includes('(')) {
    chips.push(<Chip key="memory_type" label={`Type: ${outputObj.memory_type as string}`} size="small" color="secondary" variant="outlined" />);
  }
  return chips;
}

function outputChips(event: SelectedTraceEvent): JSX.Element | null {
  const output = event.output;
  if (typeof output !== 'object' || output === null) return null;
  const extraData = output.extra_data as Record<string, unknown> | undefined;
  let chips = extraData ? extraDataChips(event.description, extraData) : [];
  if (chips.length === 0) chips = outputFieldChips(event.description, output);
  return chips.length > 0 ? <>{chips}</> : null;
}

// The "(type)" suffix of a memory description, e.g. "Memory Write (short_term)".
function memoryTypeChip(description: string): JSX.Element | null {
  const memTypeMatch = description.match(/\(([^)]+)\)/);
  if (!memTypeMatch) return null;
  return <Chip label={`Type: ${memTypeMatch[1]}`} size="small" color="secondary" variant="outlined" />;
}

// The query the memory operation ran. The bridge / chat handlers put the same
// `query` in extra_data and trace_metadata; the panel shows it IN FULL — a
// recall query is usually the task description, and a 200-char cut hid most of it.
function memoryQueryBlock(event: SelectedTraceEvent): JSX.Element | null {
  const output = event.output;
  if (typeof output !== 'object' || output === null) return null;
  const extraData = output.extra_data as Record<string, unknown> | undefined;
  const query = extraData?.query || output.query || event.extraData?.query;
  if (!query) return null;
  return (
    <Box sx={{ mb: 1, p: 1, bgcolor: 'action.hover', borderRadius: 1 }}>
      <Typography variant="caption" color="text.secondary" display="block">
        Query run against memory:
      </Typography>
      <Typography
        variant="body2"
        sx={{ fontFamily: 'monospace', fontSize: '0.85rem', whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}
      >
        {String(query)}
      </Typography>
      {extraData?.distilled_query ? (
        <Typography variant="caption" color="text.secondary" display="block" sx={{ mt: 0.5 }}>
          Distilled to:{' '}
          <span style={{ fontFamily: 'monospace' }}>{String(extraData.distilled_query)}</span>
          {extraData.exploration_rounds
            ? ` · ${String(extraData.exploration_rounds)} exploration round(s)`
            : ''}
        </Typography>
      ) : null}
    </Box>
  );
}

// Detail block for memory_* events: read/write badge, memory type, the chips
// from the output, and the query run against memory.
export function TraceMemoryDetails({ event }: { event: SelectedTraceEvent }) {
  return (
    <Box sx={{ mb: 2 }}>
      <Typography variant="subtitle2" gutterBottom sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
        <StorageIcon fontSize="small" />
        Memory Operation Details
      </Typography>
      <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 1, mb: 1 }}>
        {event.type === 'memory_write' && (
          <Chip icon={<StorageIcon />} label="Write" size="small" color="primary" variant="filled" />
        )}
        {event.type === 'memory_retrieval' && (
          <Chip icon={<StorageIcon />} label="Read" size="small" color="success" variant="filled" />
        )}
        {memoryTypeChip(event.description)}
        {outputChips(event)}
      </Box>
      {memoryQueryBlock(event)}
    </Box>
  );
}
