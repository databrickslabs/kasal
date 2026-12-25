import React from 'react';
import {
  Typography,
  Box,
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  IconButton,
  Stack,
  DialogContentText
} from '@mui/material';
import ModelIcon from '@mui/icons-material/ModelTraining';
import SaveIcon from '@mui/icons-material/Save';
import CloseIcon from '@mui/icons-material/Close';
import { useTranslation } from 'react-i18next';

import type { ModelConfig } from '../../../../../types/config/models';
import type { EditableModel } from './modelConfigModel';
import { ModelIdentityFields, ModelParameterFields, ModelThinkingFields } from './ModelEditFields';
import { useModelEditDialog } from './useModelEditDialog';

interface ModelEditDialogProps {
  open: boolean;
  onClose: () => void;
  model: EditableModel | null;
  onSave: (key: string, model: ModelConfig) => void;
  isNew?: boolean;
}

const ModelEditTitle: React.FC<{ isNew: boolean; onClose: () => void }> = ({ isNew, onClose }) => {
  const { t } = useTranslation();
  return (
    <DialogTitle sx={{
      borderBottom: '1px solid',
      borderColor: 'divider',
      p: 3
    }}>
      <Box sx={{ display: 'flex', alignItems: 'center' }}>
        <ModelIcon sx={{ mr: 1.5, color: 'primary.main', fontSize: '1.5rem' }} />
        {isNew
          ? <Typography variant="h5">{t('configuration.models.add', { defaultValue: 'Add New Model' })}</Typography>
          : <Typography variant="h5">{t('configuration.models.edit', { defaultValue: 'Edit Model' })}</Typography>}
      </Box>
      <IconButton
        onClick={onClose}
        sx={{
          position: 'absolute',
          right: 16,
          top: 16,
          color: 'text.secondary',
          '&:hover': {
            bgcolor: 'action.hover',
            color: 'primary.main'
          }
        }}
      >
        <CloseIcon />
      </IconButton>
    </DialogTitle>
  );
};

const ModelEditActions: React.FC<{ onClose: () => void; onSave: () => void; saveDisabled: boolean }> = ({
  onClose,
  onSave,
  saveDisabled,
}) => {
  const { t } = useTranslation();
  return (
    <DialogActions sx={{ px: 3, py: 2.5, borderTop: '1px solid', borderColor: 'divider' }}>
      <Button onClick={onClose}>
        {t('common.cancel', { defaultValue: 'Cancel' })}
      </Button>
      <Button
        onClick={onSave}
        variant="contained"
        startIcon={<SaveIcon />}
        disabled={saveDisabled}
        sx={{ px: 3 }}
      >
        {t('common.save', { defaultValue: 'Save' })}
      </Button>
    </DialogActions>
  );
};

export const ModelEditDialog: React.FC<ModelEditDialogProps> = ({
  open,
  onClose,
  model,
  onSave,
  isNew = false
}) => {
  const dialog = useModelEditDialog(model, isNew, onSave, onClose);
  const { editedModel, errors } = dialog;

  if (!editedModel) return null;

  return (
    <Dialog
      open={open}
      onClose={onClose}
      maxWidth="md"
      fullWidth
      PaperProps={{
        sx: {
          overflowY: 'visible',
          borderRadius: 2,
          boxShadow: '0 8px 32px rgba(0,0,0,0.12)'
        }
      }}
    >
      <ModelEditTitle isNew={isNew} onClose={onClose} />
      <DialogContent sx={{ p: 3 }}>
        <Stack spacing={3} sx={{ mt: 1 }}>
          <ModelIdentityFields
            model={editedModel}
            errors={errors}
            isNew={isNew}
            onTextChange={dialog.handleTextChange}
            onSelectChange={dialog.handleSelectChange}
            onParamsChange={params => dialog.patchModel({ params })}
          />
          <ModelParameterFields model={editedModel} errors={errors} onTextChange={dialog.handleTextChange} />
          <ModelThinkingFields model={editedModel} onPatch={dialog.patchModel} />
        </Stack>
      </DialogContent>
      <ModelEditActions onClose={onClose} onSave={dialog.handleSave} saveDisabled={Object.keys(errors).length > 0} />
    </Dialog>
  );
};

export const ConfirmDeleteDialog: React.FC<{
  open: boolean;
  modelKey: string;
  onClose: () => void;
  onConfirm: () => void;
}> = ({ open, modelKey, onClose, onConfirm }) => {
  const { t } = useTranslation();

  return (
    <Dialog
      open={open}
      onClose={onClose}
      aria-labelledby="alert-dialog-title"
      aria-describedby="alert-dialog-description"
    >
      <DialogTitle id="alert-dialog-title">
        {t('configuration.models.confirmDeleteTitle', { defaultValue: 'Delete Model?' })}
      </DialogTitle>
      <DialogContent>
        <DialogContentText id="alert-dialog-description">
          {t('configuration.models.confirmDeleteMessage', {
            defaultValue: 'Are you sure you want to delete the model {{modelKey}}? This action cannot be undone.',
            modelKey
          })}
        </DialogContentText>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose} color="primary">
          {t('common.cancel', { defaultValue: 'Cancel' })}
        </Button>
        <Button onClick={onConfirm} color="error" variant="contained" autoFocus>
          {t('common.delete', { defaultValue: 'Delete' })}
        </Button>
      </DialogActions>
    </Dialog>
  );
};
