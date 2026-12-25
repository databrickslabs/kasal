import { useState } from 'react';
import { Box, Button, CircularProgress, Collapse, Dialog, DialogActions, DialogContent, DialogTitle, IconButton, Typography } from '@mui/material';
import CloseIcon from '@mui/icons-material/Close';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import ExpandLessIcon from '@mui/icons-material/ExpandLess';
import PaginatedOutput from '../../../../shared/ui/PaginatedOutput';
import { LlmEventDetails } from '../LlmEventDetails';
import { isLlmEvent } from '../llmEventText';
import TracePlanView from '../TracePlanView';
import { extractPlanItems } from '../../trace/lib/plan';
import type { SelectedTraceEvent } from '../../../../types/execution/trace';
import { TraceMemoryDetails } from './TraceMemoryDetails';
import { TraceGuardrailDetails, TraceToolUsageDetails } from './TraceEventSpecialDetails';
import { isGuardrailEventType, isMemoryEventType, isToolUsageEventType } from './traceEventKinds';

export interface TraceEventDetailsDialogProps {
  selectedEvent: SelectedTraceEvent | null;
  setSelectedEvent: (event: SelectedTraceEvent | null) => void;
  formatDuration: (ms: number) => string;
}

// The row's output: an LLM event gets its own details; anything else is the
// paginated output, with a plan folded behind a toggle when one is shown above.
function TraceEventOutput({
  event,
  showRawPlanJson,
  setShowRawPlanJson,
}: {
  event: SelectedTraceEvent;
  showRawPlanJson: boolean;
  setShowRawPlanJson: (updater: (open: boolean) => boolean) => void;
}) {
  if (isLlmEvent(event.type)) return <LlmEventDetails event={event} />;

  // A plan already rendered as a checklist above, so the JSON
  // is the same content a second time — and it is the taller
  // half, which pushes the readable part off the screen. Folded
  // behind a toggle rather than dropped: it is still the payload
  // you want the moment the checklist looks wrong.
  const hasPlanView = extractPlanItems(event.output) !== null;
  const output = (
    <PaginatedOutput
      content={event.output}
      pageSize={10000}
      enableMarkdown={true}
      showCopyButton={true}
      maxHeight="55vh"
      eventType={event.type}
    />
  );
  if (!hasPlanView) return output;
  return (
    <Box>
      <Button
        size="small"
        onClick={() => setShowRawPlanJson((open) => !open)}
        startIcon={showRawPlanJson ? <ExpandLessIcon /> : <ExpandMoreIcon />}
        sx={{ textTransform: 'none' }}
      >
        {showRawPlanJson ? 'Hide raw event data' : 'Show raw event data'}
      </Button>
      <Collapse in={showRawPlanJson} unmountOnExit>
        <Box sx={{ mt: 1 }}>{output}</Box>
      </Collapse>
    </Box>
  );
}

// The body of an event's output dialog: plan checklist, the specialised detail
// block for its type, the loading hint, then the output itself.
function TraceEventBody({
  event,
  showRawPlanJson,
  setShowRawPlanJson,
}: {
  event: SelectedTraceEvent;
  showRawPlanJson: boolean;
  setShowRawPlanJson: (updater: (open: boolean) => boolean) => void;
}) {
  return (
    <Box sx={{ position: 'relative' }}>
      {/* The agent's own plan for the task, when this event carries
          one — either the engine's plan_updated event or a `todo`
          tool call. Raw JSON cannot answer "how far along is it". */}
      {(() => {
        const planItems = extractPlanItems(event.output);
        return planItems ? <TracePlanView items={planItems} /> : null;
      })()}

      {/* Special formatting for memory operations */}
      {isMemoryEventType(event.type) ? <TraceMemoryDetails event={event} /> : null}

      {/* Special formatting for tool usage */}
      {isToolUsageEventType(event.type) ? <TraceToolUsageDetails event={event} /> : null}

      {/* Special formatting for guardrail events */}
      {isGuardrailEventType(event.type) ? <TraceGuardrailDetails event={event} /> : null}

      {/* The row's output. What the browser holds may be the live
          500-char pipe preview, so the stored row is fetched when the
          dialog opens — show that it is in flight. */}
      {event.isLoadingOutput && (
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 1 }}>
          <CircularProgress size={14} />
          <Typography variant="caption" color="text.secondary">
            Loading the full output…
          </Typography>
        </Box>
      )}

      <TraceEventOutput
        event={event}
        showRawPlanJson={showRawPlanJson}
        setShowRawPlanJson={setShowRawPlanJson}
      />
    </Box>
  );
}

// The output details dialog for one timeline event.
export function TraceEventDetailsDialog({ selectedEvent, setSelectedEvent, formatDuration }: TraceEventDetailsDialogProps) {
  // When a plan renders as a checklist the JSON underneath is the same content
  // twice, and the checklist is the answer to the question being asked. Kept,
  // but folded away — it is still the debug payload when something looks wrong.
  const [showRawPlanJson, setShowRawPlanJson] = useState(false);

  return (
    <Dialog
      open={!!selectedEvent}
      onClose={() => setSelectedEvent(null)}
      maxWidth="md"
      fullWidth
      // Remount per event: without this the raw-JSON toggle stays open from
      // whichever event was inspected last, so the next plan opens expanded.
      key={selectedEvent ? `${selectedEvent.type}-${selectedEvent.traceId ?? selectedEvent.description}` : 'none'}
      TransitionProps={{ onExited: () => setShowRawPlanJson(false) }}
    >
      {selectedEvent && (
        <>
          <DialogTitle sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <Box>
              <Typography variant="h6">{selectedEvent.description}</Typography>
              <Typography variant="caption" color="text.secondary">
                Event Type: {selectedEvent.type}
              </Typography>
              {selectedEvent.intrinsicMs != null && (
                <Typography variant="caption" color="text.secondary" sx={{ display: 'block' }}>
                  Measured operation time: {formatDuration(selectedEvent.intrinsicMs)}
                </Typography>
              )}
            </Box>
            <IconButton onClick={() => setSelectedEvent(null)} size="small">
              <CloseIcon />
            </IconButton>
          </DialogTitle>
          <DialogContent dividers>
            <TraceEventBody
              event={selectedEvent}
              showRawPlanJson={showRawPlanJson}
              setShowRawPlanJson={setShowRawPlanJson}
            />
          </DialogContent>
          <DialogActions>
            <Button onClick={() => setSelectedEvent(null)} size="small">
              Close
            </Button>
          </DialogActions>
        </>
      )}
    </Dialog>
  );
}
