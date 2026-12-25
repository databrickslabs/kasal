import React from 'react';
import {
  Alert,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogContentText,
  DialogTitle,
  Snackbar,
} from '@mui/material';
import { type RecordsBrowserModel } from './useRecordsBrowser';

/** Confirmation before "Delete all memory records". */
export const DeleteRecordsDialog: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Dialog
    open={browser.deletion.confirmOpen}
    onClose={() => !browser.deletion.deleting && browser.deletion.setConfirmOpen(false)}
    maxWidth="xs"
    fullWidth
  >
    <DialogTitle>Delete all memory records?</DialogTitle>
    <DialogContent>
      <DialogContentText>
        This permanently removes every memory record your crews
        have stored on the active backend ({browser.backendLabel}). Running
        crews will start with empty recall until new records are saved.
      </DialogContentText>
      {browser.records.length > 0 && (
        <Alert severity="warning" sx={{ mt: 2 }}>
          {browser.records.length} record{browser.records.length === 1 ? '' : 's'} currently visible
          {browser.backend === 'default'
            ? ' (stored locally in per-group SQLite databases)'
            : ''}
          .
        </Alert>
      )}
    </DialogContent>
    <DialogActions>
      <Button
        onClick={() => browser.deletion.setConfirmOpen(false)}
        disabled={browser.deletion.deleting}
      >
        Cancel
      </Button>
      <Button
        color="error"
        onClick={browser.deletion.deleteAll}
        disabled={browser.deletion.deleting}
      >
        {browser.deletion.deleting ? 'Deleting…' : 'Delete all'}
      </Button>
    </DialogActions>
  </Dialog>
);

/** Toast for the outcome of a delete. */
export const FeedbackSnackbar: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => {
  const { feedback, setFeedback } = browser.deletion;
  return (
    <Snackbar
      open={!!feedback}
      autoHideDuration={5000}
      onClose={() => setFeedback(null)}
      anchorOrigin={{ vertical: 'bottom', horizontal: 'center' }}
    >
      {feedback ? (
        <Alert severity={feedback.severity} onClose={() => setFeedback(null)}>
          {feedback.message}
        </Alert>
      ) : undefined}
    </Snackbar>
  );
};
