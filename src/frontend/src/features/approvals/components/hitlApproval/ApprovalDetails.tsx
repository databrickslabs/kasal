import React from 'react';
import {
  Alert,
  Box,
  Button,
  Chip,
  CircularProgress,
  Divider,
  TextField,
  Typography,
} from '@mui/material';
import {
  AccessTime as TimeIcon,
  EditNote as EditNoteIcon,
} from '@mui/icons-material';
import type { HITLApprovalResponse } from '../../../../api/execution/HITLService';
import {
  extractPipelineConfig,
  formatTimeRemaining,
  gateConfigOf,
  gateHeadline,
  outputSizeSuffix,
  shortGateId,
  type GateConfigView,
} from './hitlApprovalUtils';
import PreviousOutputSection from './PreviousOutputSection';
import type { HITLApprovalViewModel } from './useHITLApprovalDialog';

/** The ask, first and largest, then who is blocked and the status chips. */
const GateSummary: React.FC<{ approval: HITLApprovalResponse; gateConfig: GateConfigView; isToolCall: boolean }> = ({
  approval, gateConfig, isToolCall,
}) => (
  <>
    {/* The ask, first and largest — everything else is supporting detail. */}
    <Typography variant="h6" sx={{ fontWeight: 600, lineHeight: 1.35 }}>
      {gateHeadline(gateConfig)}
    </Typography>

    {/* Who is blocked and what happens either way. The consequence of
        denying is not obvious, so it is stated rather than implied. */}
    {isToolCall && (
      <Typography variant="body2" color="text.secondary" sx={{ mt: 0.5 }}>
        <strong>{gateConfig.agent_role || 'An agent'}</strong> is paused waiting
        for this call. Denying lets it continue without the tool.
      </Typography>
    )}

    <Box display="flex" alignItems="center" gap={1} sx={{ mt: 1.5, mb: 2 }}>
      <Chip
        label={approval.is_expired ? 'Expired' : 'Awaiting your decision'}
        size="small"
        color={approval.is_expired ? 'error' : 'warning'}
      />
      {/* Time-remaining is meaningless once expired, and the status chip
          already says so — showing both just repeats the word twice. */}
      {!approval.is_expired && (
        <Chip
          icon={<TimeIcon />}
          label={formatTimeRemaining(approval.expires_at)}
          size="small"
          variant="outlined"
        />
      )}
    </Box>
  </>
);

/** Tool arguments — the thing actually being authorised, so it is
    labelled and readable rather than an unexplained JSON blob. */
const ToolArguments: React.FC<{ args: Record<string, string> | undefined }> = ({ args }) => (
  <Box mb={2}>
    <Typography
      variant="caption"
      color="text.secondary"
      sx={{ fontWeight: 600, textTransform: 'uppercase', letterSpacing: 0.5 }}
    >
      Arguments
    </Typography>
    <Box
      component="pre"
      sx={{
        mt: 0.5,
        mb: 0,
        p: 1.5,
        bgcolor: 'action.hover',
        border: '1px solid',
        borderColor: 'divider',
        borderRadius: 1,
        fontSize: '0.8rem',
        fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
        overflowX: 'auto',
        maxHeight: 200,
      }}
    >
      {JSON.stringify(args ?? {}, null, 2)}
    </Box>
  </Box>
);

/** Output still lazy-loading (status omits it; fetched via getApproval) */
const OutputLoadingNotice: React.FC<{ size: number | null | undefined }> = ({ size }) => (
  <Box mb={2} display="flex" alignItems="center" gap={1}>
    <CircularProgress size={16} />
    <Typography variant="body2" color="text.secondary">
      Loading output for review
      {outputSizeSuffix(size)}
    </Typography>
  </Box>
);

/** Review in Config Editor — detect pipeline_config in previous_crew_output */
const ConfigEditorButton: React.FC<{ vm: HITLApprovalViewModel; approval: HITLApprovalResponse }> = ({ vm, approval }) => {
  if (!approval?.previous_crew_output) return null;
  // Reuse the memoized parse (no re-parse on keystroke).
  const configData = extractPipelineConfig(vm.parsedPreviousOutput);
  if (!configData) return null;

  return (
    <Button
      variant="outlined"
      size="small"
      startIcon={<EditNoteIcon />}
      onClick={() => {
        vm.onClose();
        vm.navigate('/config-editor', {
          state: {
            config: configData,
            source: `HITL Review: ${approval.previous_crew_name || 'Unknown crew'}`,
            jobId: approval.execution_id,
            approvalId: approval.id,
          },
        });
      }}
      sx={{ mb: 2 }}
    >
      Review &amp; Edit in Config Editor
    </Button>
  );
};

/** Metadata — provenance, deliberately the quietest thing on screen. */
const ApprovalMetadata: React.FC<{ approval: HITLApprovalResponse }> = ({ approval }) => (
  <Box
    display="flex"
    flexWrap="wrap"
    gap={2}
    sx={{ pt: 1.5, borderTop: '1px solid', borderColor: 'divider' }}
  >
    <Box>
      <Typography variant="caption" color="text.secondary" display="block">
        Gate
      </Typography>
      <Typography variant="body2" fontFamily="monospace">
        {shortGateId(approval.gate_node_id)}
      </Typography>
    </Box>
    <Box>
      <Typography variant="caption" color="text.secondary" display="block">
        Created
      </Typography>
      <Typography variant="body2">
        {new Date(approval.created_at).toLocaleString()}
      </Typography>
    </Box>
  </Box>
);

/** The previous crew, the BI artifacts and its output (loading, or the section). */
const PreviousWork: React.FC<{ vm: HITLApprovalViewModel; approval: HITLApprovalResponse }> = ({ vm, approval }) => (
  <>
    {/* Previous Crew Info */}
    {approval.previous_crew_name && (
      <Typography variant="body2" color="text.secondary" gutterBottom>
        Waiting after: <strong>{approval.previous_crew_name}</strong>
      </Typography>
    )}

    <Divider sx={{ my: 2 }} />

    {/* The crew's own answer is often a markdown SUMMARY, not the structured
        JSON — so parsing previous_crew_output can't surface the config/UCMV
        downloads. Fetch the real artifacts from conversion_history by
        execution_id instead (config-gen JSON + "Review & edit config" here at
        the gate; UCMV YAML/SQL once that step has run). Renders nothing when
        there are none. */}
    {vm.biArtifactsNode}

    {vm.outputLoading && !approval.previous_crew_output && (
      <OutputLoadingNotice size={approval.previous_crew_output_size} />
    )}

    {approval.previous_crew_output && (
      <PreviousOutputSection
        output={approval.previous_crew_output}
        content={vm.previousOutputContent}
        fullScreen={vm.outputFullScreen}
        setFullScreen={vm.setOutputFullScreen}
      />
    )}
  </>
);

/** Default view: the approval's details, the inline comment and its metadata. */
const ApprovalDetails: React.FC<{ vm: HITLApprovalViewModel; approval: HITLApprovalResponse }> = ({ vm, approval }) => {
  const gateConfig = gateConfigOf(approval);
  const isToolCall = gateConfig.kind === 'tool_call';

  return (
    <Box>
      <GateSummary approval={approval} gateConfig={gateConfig} isToolCall={isToolCall} />
      {isToolCall && <ToolArguments args={gateConfig.tool_args} />}
      <PreviousWork vm={vm} approval={approval} />
      <ConfigEditorButton vm={vm} approval={approval} />

      {/* The optional comment that used to be the ENTIRE second dialog.
          Inline and single-line here: available without costing a click,
          and small enough not to compete with the decision itself. */}
      <TextField
        label={vm.requiresComment ? 'Comment required to approve' : 'Comment (optional)'}
        required={vm.requiresComment}
        fullWidth
        size="small"
        value={vm.comment}
        onChange={(e) => vm.setComment(e.target.value)}
        disabled={vm.actionLoading || approval.is_expired}
        sx={{ mt: 1, mb: 2 }}
      />

      <ApprovalMetadata approval={approval} />

      {vm.error && (
        <Alert severity="error" sx={{ mt: 2 }}>
          {vm.error}
        </Alert>
      )}
    </Box>
  );
};

export default ApprovalDetails;
