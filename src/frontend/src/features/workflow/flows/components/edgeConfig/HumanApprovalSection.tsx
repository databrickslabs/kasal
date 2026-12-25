import React from 'react';
import {
  Box,
  Checkbox,
  FormControl,
  FormControlLabel,
  InputLabel,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import { PanTool as PanToolIcon } from '@mui/icons-material';
import type { HITLConfig } from './edgeConfigTypes';
import { formatTimeout, parseTimeout } from './edgeConfigModel';

interface HitlProps {
  hitl: HITLConfig;
  updateHitl: (patch: Partial<HITLConfig>) => void;
}

const TimeoutFields: React.FC<HitlProps> = ({ hitl, updateHitl }) => (
  <Box sx={{ display: 'flex', gap: 2 }}>
    <TextField
      size="small"
      type="number"
      label="Timeout (seconds)"
      value={hitl.timeout_seconds}
      onChange={(e) => updateHitl({ timeout_seconds: parseTimeout(e.target.value) })}
      sx={{ width: 150 }}
      helperText={formatTimeout(hitl.timeout_seconds)}
    />
    <FormControl size="small" sx={{ minWidth: 200 }}>
      <InputLabel>On Timeout</InputLabel>
      <Select
        value={hitl.timeout_action}
        label="On Timeout"
        onChange={(e) => updateHitl({ timeout_action: e.target.value as HITLConfig['timeout_action'] })}
      >
        <MenuItem value="auto_reject">Auto-reject (allow retry)</MenuItem>
        <MenuItem value="fail">Fail flow execution</MenuItem>
      </Select>
    </FormControl>
  </Box>
);

const HitlSettings: React.FC<HitlProps> = ({ hitl, updateHitl }) => (
  <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2, pl: 4 }}>
    <TextField
      fullWidth
      size="small"
      label="Approval Message"
      placeholder="Message shown to approvers..."
      value={hitl.message}
      onChange={(e) => updateHitl({ message: e.target.value })}
      multiline
      rows={2}
      helperText="This message will be displayed to reviewers when requesting approval"
    />
    <TimeoutFields hitl={hitl} updateHitl={updateHitl} />
    <FormControlLabel
      control={
        <Checkbox size="small" checked={hitl.require_comment} onChange={(e) => updateHitl({ require_comment: e.target.checked })} />
      }
      label={<Typography variant="body2" sx={{ fontSize: '0.8rem' }}>Require a comment to approve</Typography>}
      sx={{ ml: 0 }}
    />
  </Box>
);

/** Pause the flow at this connection until a person approves it. */
const HumanApprovalSection: React.FC<HitlProps> = ({ hitl, updateHitl }) => (
  <Box sx={{ mt: 2 }}>
    <FormControlLabel
      control={
        <Checkbox size="small" checked={hitl.enabled} onChange={(e) => updateHitl({ enabled: e.target.checked })} />
      }
      label={
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <PanToolIcon sx={{ fontSize: 18, color: 'text.secondary' }} />
          <Typography variant="body2" sx={{ fontSize: '0.85rem', fontWeight: 600, color: 'text.primary' }}>
            Require human approval
          </Typography>
        </Box>
      }
      sx={{ ml: 0, mb: hitl.enabled ? 2 : 0 }}
    />
    {hitl.enabled && <HitlSettings hitl={hitl} updateHitl={updateHitl} />}
  </Box>
);

export default HumanApprovalSection;
