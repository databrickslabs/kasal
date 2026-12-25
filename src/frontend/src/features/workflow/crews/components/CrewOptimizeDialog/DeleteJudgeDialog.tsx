import React from 'react';
import {
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Typography,
} from '@mui/material';
import type { JudgeEditor } from './useJudgeEditor';

/** Delete library judge — confirm first; crew-assigned copies survive. */
const DeleteJudgeDialog: React.FC<{ editor: JudgeEditor }> = ({ editor }) => {
  const { deleteJudgeTarget, setDeleteJudgeTarget, deletingJudge, handleDeleteLibraryJudge } =
    editor;
  return (
    <Dialog open={Boolean(deleteJudgeTarget)} onClose={() => setDeleteJudgeTarget(null)}>
      <DialogTitle>Delete judge “{deleteJudgeTarget?.name}”?</DialogTitle>
      <DialogContent>
        <Typography variant="body2" color="text.secondary">
          The judge is removed from the shared library. Crews that already have
          it assigned keep their own copy until it is unassigned there.
        </Typography>
      </DialogContent>
      <DialogActions>
        <Button onClick={() => setDeleteJudgeTarget(null)}>Cancel</Button>
        <Button
          color="error"
          variant="contained"
          disabled={deletingJudge}
          onClick={() => void handleDeleteLibraryJudge()}
        >
          {deletingJudge ? 'Deleting…' : 'Delete'}
        </Button>
      </DialogActions>
    </Dialog>
  );
};

export default DeleteJudgeDialog;
