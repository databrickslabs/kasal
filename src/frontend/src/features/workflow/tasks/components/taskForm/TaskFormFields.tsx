/**
 * The task's own text: name, description and expected output.
 */
import React from 'react';
import { TextField } from '@mui/material';
import type { Task } from '../../../../../api/workflow/TaskService';
import { ExpandableTextField } from '../../../shared/entityForm/ExpandableTextField';
import { NAME_FIELD_SX } from '../../../shared/entityForm/formStyles';

export type TaskTextField = 'description' | 'expected_output';

interface TaskFormFieldsProps {
  formData: Task;
  onChange: (field: keyof Task, value: string) => void;
  onExpand: (field: TaskTextField) => void;
}

export const TaskFormFields: React.FC<TaskFormFieldsProps> = ({ formData, onChange, onExpand }) => (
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
    <ExpandableTextField
      label="Description"
      value={formData.description}
      onChange={(value) => onChange('description', value)}
      rows={3}
      required
      onExpand={() => onExpand('description')}
      expandTitle="Expand description"
    />
    <ExpandableTextField
      label="Expected Output"
      value={formData.expected_output}
      onChange={(value) => onChange('expected_output', value)}
      rows={3}
      required
      onExpand={() => onExpand('expected_output')}
      expandTitle="Expand expected output"
    />
  </>
);
