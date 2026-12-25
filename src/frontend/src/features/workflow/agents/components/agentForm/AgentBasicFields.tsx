/**
 * The agent's identity: name, role, goal and backstory.
 */
import React from 'react';
import { TextField } from '@mui/material';
import { ExpandableTextField } from '../../../shared/entityForm/ExpandableTextField';
import { NAME_FIELD_SX } from '../../../shared/entityForm/formStyles';
import type { AgentSectionProps, AgentTextField } from './agentFormModel';

interface AgentBasicFieldsProps extends AgentSectionProps {
  onExpand: (field: AgentTextField) => void;
}

export const AgentBasicFields: React.FC<AgentBasicFieldsProps> = ({ formData, onChange, onExpand }) => (
  <>
    <TextField
      fullWidth
      label="Name"
      value={formData.name}
      onChange={(e) => onChange('name', e.target.value)}
      required
      margin="normal"
      sx={NAME_FIELD_SX}
    />
    <TextField
      fullWidth
      label="Role"
      value={formData.role}
      onChange={(e) => onChange('role', e.target.value)}
      required
    />
    <ExpandableTextField
      label="Goal"
      value={formData.goal}
      onChange={(value) => onChange('goal', value)}
      rows={2}
      required
      onExpand={() => onExpand('goal')}
      expandTitle="Expand goal"
    />
    <ExpandableTextField
      label="Backstory"
      value={formData.backstory}
      onChange={(value) => onChange('backstory', value)}
      rows={3}
      required
      onExpand={() => onExpand('backstory')}
      expandTitle="Expand backstory"
    />
  </>
);
