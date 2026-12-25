import { Box, Chip, Typography } from '@mui/material';
import type { SelectedTraceEvent } from '../../../../types/execution/trace';

// Detail blocks for tool-usage and guardrail events in the output dialog.

export function TraceToolUsageDetails({ event }: { event: SelectedTraceEvent }) {
  return (
    <Box>
      <Typography variant="subtitle2" gutterBottom>
        Tool Usage Details
      </Typography>
      {typeof event.output === 'object' && event.output && (
        <Box sx={{ mb: 2 }}>
          {('tool_name' in event.output) && (
            <Chip
              label={`Tool: ${event.output.tool_name as string}`}
              sx={{ mr: 1, mb: 1 }}
              size="small"
              color="info"
            />
          )}
        </Box>
      )}
    </Box>
  );
}

type GuardrailVerdict = 'passed' | 'failed' | 'unknown';

function guardrailVerdict(success: unknown, validationValid: unknown): GuardrailVerdict {
  if (success === true || validationValid === true) return 'passed';
  if (success === false || validationValid === false) return 'failed';
  return 'unknown';
}

const VERDICT_CHIP: Record<GuardrailVerdict, { label: string; color: 'success' | 'error' | 'default' }> = {
  passed: { label: 'Passed', color: 'success' },
  failed: { label: 'Failed', color: 'error' },
  unknown: { label: 'Unknown', color: 'default' },
};

export function TraceGuardrailDetails({ event }: { event: SelectedTraceEvent }) {
  const extraData = event.extraData;
  return (
    <Box>
      <Typography variant="subtitle2" gutterBottom>
        Guardrail Validation Details
      </Typography>
      {extraData && (
        <Box sx={{ mb: 2 }}>
          {(() => {
            const success = extraData.success;
            const validationValid = extraData.validation_valid;
            const validationMessage = extraData.validation_message;
            const guardrailDescription = extraData.guardrail_description;
            const taskName = extraData.task_name;
            const retryCount = extraData.retry_count;
            const verdict = VERDICT_CHIP[guardrailVerdict(success, validationValid)];

            return (
              <>
                <Chip
                  label={verdict.label}
                  sx={{ mr: 1, mb: 1 }}
                  size="small"
                  color={verdict.color}
                />
                {taskName && (
                  <Chip label={`Task: ${taskName}`} sx={{ mr: 1, mb: 1 }} size="small" color="info" />
                )}
                {retryCount !== undefined && Number(retryCount) > 0 && (
                  <Chip label={`Retries: ${retryCount}`} sx={{ mr: 1, mb: 1 }} size="small" color="warning" />
                )}
                {guardrailDescription && (
                  <Box sx={{ mt: 2, p: 2, bgcolor: 'grey.100', borderRadius: 1 }}>
                    <Typography variant="caption" color="text.secondary" display="block" gutterBottom>
                      Validation Criteria:
                    </Typography>
                    <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap' }}>
                      {String(guardrailDescription)}
                    </Typography>
                  </Box>
                )}
                {validationMessage && (
                  <Box sx={{ mt: 2, p: 2, bgcolor: validationValid === true ? 'success.light' : validationValid === false ? 'error.light' : 'grey.100', borderRadius: 1 }}>
                    <Typography variant="caption" color="text.secondary" display="block" gutterBottom>
                      Validation Result:
                    </Typography>
                    <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap' }}>
                      {String(validationMessage)}
                    </Typography>
                  </Box>
                )}
              </>
            );
          })()}
        </Box>
      )}
    </Box>
  );
}
