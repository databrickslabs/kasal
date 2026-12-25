import React from 'react';
import {
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControl,
  InputLabel,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import GavelIcon from '@mui/icons-material/Gavel';
import type { JudgeEditor } from './useJudgeEditor';

interface EditJudgeDialogProps {
  editor: JudgeEditor;
  models: string[];
}

/** Edit judge — instructions and/or model; saving registers a new
 *  version under the same registry name (latest version wins). */
const EditJudgeDialog: React.FC<EditJudgeDialogProps> = ({ editor, models }) => {
  const {
    editJudge,
    setEditJudge,
    editInstructions,
    setEditInstructions,
    editModel,
    setEditModel,
    savingEdit,
    handleUpdateJudge,
  } = editor;
  return (
    <Dialog
      open={Boolean(editJudge)}
      onClose={() => setEditJudge(null)}
      fullWidth
      maxWidth="sm"
    >
      <DialogTitle sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
        <GavelIcon fontSize="small" color="primary" />
        Edit judge — {editJudge?.name}
      </DialogTitle>
      <DialogContent>
        <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 2 }}>
          {editJudge?.crew_id
            ? 'This judge is assigned to this crew — changes apply to the next optimization run.'
            : 'This is a shared library judge — copies already assigned to crews keep their current version until re-assigned.'}
        </Typography>
        <FormControl size="small" fullWidth sx={{ mb: 2 }}>
          <InputLabel>Judge model</InputLabel>
          <Select
            value={editModel}
            label="Judge model"
            onChange={(e) => setEditModel(e.target.value)}
          >
            <MenuItem value="">
              <em>Keep current{editJudge?.model ? ` (${editJudge.model})` : ''}</em>
            </MenuItem>
            {models.map((key) => (
              <MenuItem key={key} value={key}>
                {key}
              </MenuItem>
            ))}
          </Select>
        </FormControl>
        <TextField
          fullWidth
          multiline
          minRows={4}
          maxRows={14}
          size="small"
          label="Evaluation criteria (plain language)"
          value={editInstructions}
          onChange={(e) => setEditInstructions(e.target.value)}
          helperText="Reference the answer as {{ outputs }} — added automatically when missing."
        />
      </DialogContent>
      <DialogActions>
        <Button onClick={() => setEditJudge(null)}>Cancel</Button>
        <Button
          variant="contained"
          disabled={savingEdit || (!editInstructions.trim() && !editModel)}
          onClick={() => void handleUpdateJudge()}
        >
          {savingEdit ? 'Saving…' : 'Save'}
        </Button>
      </DialogActions>
    </Dialog>
  );
};

export default EditJudgeDialog;
