/**
 * Draft state of the add/edit model dialog: the edited model and its field errors.
 */

import React, { useEffect } from 'react';
import type { SelectChangeEvent } from '@mui/material';

import type { ModelConfig } from '../../../../../types/config/models';
import {
  type EditableModel,
  type FieldErrors,
  type ModelField,
  NEW_MODEL_DRAFT,
  parseFieldInput,
  saveErrors,
  withFieldError,
} from './modelConfigModel';

export interface ModelEditDialogState {
  editedModel: EditableModel | null;
  errors: FieldErrors;
  /** Applies a partial change to the draft (no-op while there is none). */
  patchModel: (patch: Partial<EditableModel>) => void;
  handleTextChange: (field: ModelField) => (e: React.ChangeEvent<HTMLInputElement>) => void;
  handleSelectChange: (field: ModelField) => (event: SelectChangeEvent<string>) => void;
  handleSave: () => void;
}

export function useModelEditDialog(
  model: EditableModel | null,
  isNew: boolean,
  onSave: (key: string, model: ModelConfig) => void,
  onClose: () => void,
): ModelEditDialogState {
  const [editedModel, setEditedModel] = React.useState<EditableModel | null>(model);
  const [errors, setErrors] = React.useState<FieldErrors>({});

  useEffect(() => {
    if (isNew && !model) {
      // Initialize with empty model for new model creation
      setEditedModel({ ...NEW_MODEL_DRAFT });
    } else {
      setEditedModel(model);
    }
    setErrors({});
  }, [model, isNew]);

  const setField = (field: ModelField, value: unknown) => {
    setEditedModel(prev => prev ? { ...prev, [field]: value } : null);
  };

  const handleSave = () => {
    if (!editedModel) return;
    // Validate required fields
    const newErrors = saveErrors(editedModel);

    if (Object.keys(newErrors).length > 0 || Object.keys(errors).length > 0) {
      setErrors({ ...errors, ...newErrors });
      return;
    }

    const { key, ...modelConfig } = editedModel;
    onSave(key, modelConfig);
    onClose();
  };

  return {
    editedModel,
    errors,
    patchModel: (patch) => setEditedModel(prev => (prev ? { ...prev, ...patch } : null)),
    handleTextChange: (field) => (e) => {
      const { value, error } = parseFieldInput(field, e.target.value);
      if (error !== undefined) setErrors(prev => withFieldError(prev, field, error));
      setField(field, value);
    },
    handleSelectChange: (field) => (event) => setField(field, event.target.value),
    handleSave,
  };
}
