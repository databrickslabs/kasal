import React from 'react';
import { Box, Stack, Alert } from '@mui/material';

import { ConfirmDeleteDialog, ModelEditDialog } from './modelConfiguration/ModelDialogs';
import {
  BulkToggleBar,
  ModelsFilterBar,
  ModelsHeader,
  ModelsLoadingView,
} from './modelConfiguration/ModelsPageSections';
import { ModelsTable } from './modelConfiguration/ModelsTable';
import { useModelConfiguration } from './modelConfiguration/useModelConfiguration';

const ModelConfiguration: React.FC<{ mode?: 'system' | 'workspace' | 'auto' }> = ({ mode = 'auto' }) => {
  const isSystemView = mode === 'system';
  const state = useModelConfiguration(isSystemView);
  const { modelToDelete, setModelToDelete, saving } = state;

  if (state.loading) {
    return <ModelsLoadingView />;
  }

  return (
    <Box sx={{ p: 3 }}>
      <Stack spacing={3}>
        <ModelsHeader isSystemView={isSystemView} saving={saving} onAdd={state.handleAddModel} />

        {state.error && (
          <Alert severity="error" onClose={() => state.setError(null)}>
            {state.error}
          </Alert>
        )}

        <ModelsFilterBar
          isSystemView={isSystemView}
          searchTerm={state.searchTerm}
          setSearchTerm={state.setSearchTerm}
          providerFilter={state.providerFilter}
          setProviderFilter={state.setProviderFilter}
          uniqueProviders={state.uniqueProviders}
        />

        {isSystemView && (
          <BulkToggleBar
            saving={saving}
            onEnableAll={state.handleEnableAllModels}
            onDisableAll={state.handleDisableAllModels}
          />
        )}

        <ModelsTable
          rows={state.filteredModels}
          isSystemView={isSystemView}
          saving={saving}
          onToggle={state.handleToggleModel}
          onEdit={state.handleEditModel}
          onDelete={setModelToDelete}
        />
      </Stack>

      <ModelEditDialog
        open={state.editDialogOpen}
        onClose={() => {
          state.setEditDialogOpen(false);
          state.setCurrentEditModel(null);
        }}
        model={state.currentEditModel}
        onSave={state.handleSaveModel}
        isNew={state.isNewModel}
      />

      <ConfirmDeleteDialog
        open={modelToDelete !== null}
        modelKey={modelToDelete || ''}
        onClose={() => setModelToDelete(null)}
        onConfirm={() => {
          state.handleDeleteModel(modelToDelete || '');
          setModelToDelete(null);
        }}
      />
    </Box>
  );
};

export default ModelConfiguration;
