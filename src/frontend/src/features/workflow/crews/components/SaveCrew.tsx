import React, { useRef } from 'react';
import { Dialog, DialogTitle, DialogContent, DialogActions, Button, TextField } from '@mui/material';
import { SaveCrewProps } from '../types/dialogs';
import { useSaveCrewDialog } from './saveCrew/useSaveCrewDialog';

interface SaveCrewComponentProps extends SaveCrewProps {
  disabled?: boolean;
}

/**
 * The Save Crew dialog behind `trigger`. It also answers the window events
 * that save the canvas without the dialog (`openSaveCrewDialog` with a name,
 * `updateExistingCrew`, `updateExistingCrewByName`); see `saveCrew/`.
 */
const SaveCrew: React.FC<SaveCrewComponentProps> = ({ nodes, edges, trigger, disabled = false }) => {
  const nameInputRef = useRef<HTMLInputElement>(null);
  const dialog = useSaveCrewDialog({ nodes, edges, disabled });

  return (
    <>
      {React.cloneElement(trigger, { onClick: dialog.handleClickOpen, disabled })}
      <Dialog
        open={dialog.open}
        onClose={dialog.handleClose}
        maxWidth="sm"
        fullWidth
        component="form"
        onSubmit={dialog.handleSave}
      >
        <DialogTitle>Save Crew</DialogTitle>
        <DialogContent>
          <TextField
            inputRef={nameInputRef}
            margin="dense"
            label="Crew Name"
            type="text"
            fullWidth
            value={dialog.name}
            onChange={(e) => dialog.setName(e.target.value)}
            error={!!dialog.error}
            helperText={dialog.error}
            onKeyDown={dialog.handleKeyDown}
            autoFocus
          />
        </DialogContent>
        <DialogActions>
          <Button onClick={dialog.handleClose}>Cancel</Button>
          <Button
            type="submit"
            variant="contained"
            color="primary"
          >
            Save
          </Button>
        </DialogActions>
      </Dialog>
    </>
  );
};

export default SaveCrew;
