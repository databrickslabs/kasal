/**
 * TaskForm's overlays: the error snackbar, the full-size editors for its long
 * text fields, and the Best Practices guide.
 */
import React from 'react';
import { Alert, Snackbar } from '@mui/material';
import type { Task } from '../../../../../api/workflow/TaskService';
import { ExpandedTextDialog } from '../../../shared/entityForm/ExpandableTextField';
import TaskBestPractices from '../../../../help/best-practices/TaskBestPractices';
import type { TaskTextField } from './TaskFormFields';

const TEXT_DIALOGS: ReadonlyArray<{ field: TaskTextField; title: string }> = [
  { field: 'description', title: 'Task Description' },
  { field: 'expected_output', title: 'Expected Output' },
];

interface TaskFormDialogsProps {
  error: string | null;
  onDismissError: () => void;
  formData: Task;
  onChange: (field: keyof Task, value: string) => void;
  isOpen: (field: TaskTextField) => boolean;
  onClose: (field: TaskTextField) => void;
  showBestPractices: boolean;
  onCloseBestPractices: () => void;
}

export const TaskFormDialogs: React.FC<TaskFormDialogsProps> = ({
  error, onDismissError, formData, onChange, isOpen, onClose, showBestPractices, onCloseBestPractices,
}) => (
  <>
    <Snackbar
      open={!!error}
      autoHideDuration={6000}
      onClose={onDismissError}
      anchorOrigin={{ vertical: 'top', horizontal: 'center' }}
    >
      <Alert
        onClose={onDismissError}
        severity="error"
        variant="filled"
        sx={{ width: '100%' }}
      >
        {error}
      </Alert>
    </Snackbar>
    {TEXT_DIALOGS.map(({ field, title }) => (
      <ExpandedTextDialog
        key={field}
        open={isOpen(field)}
        title={title}
        value={formData[field]}
        onChange={(value) => onChange(field, value)}
        onClose={() => onClose(field)}
      />
    ))}

    {/* Best Practices Dialog */}
    <TaskBestPractices
      open={showBestPractices}
      onClose={onCloseBestPractices}
    />
  </>
);
