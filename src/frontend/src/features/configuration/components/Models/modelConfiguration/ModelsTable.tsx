import React from 'react';
import {
  Typography,
  Paper,
  IconButton,
  Tooltip,
  Stack,
  TableContainer,
  Table,
  TableHead,
  TableBody,
  TableRow,
  TableCell,
  Switch,
  FormControlLabel,
} from '@mui/material';
import EditIcon from '@mui/icons-material/Edit';
import CloseIcon from '@mui/icons-material/Close';
import { useTranslation } from 'react-i18next';

import { formatModelLabel } from '../../../../../utils/modelDisplay';
import type { ModelConfig } from '../../../../../types/config/models';
import type { EditableModel } from './modelConfigModel';

interface ModelRowHandlers {
  onToggle: (key: string, enabled: boolean) => void;
  onEdit: (model: EditableModel) => void;
  onDelete: (key: string) => void;
}

interface ModelRowProps extends ModelRowHandlers {
  modelKey: string;
  model: ModelConfig;
  isSystemView: boolean;
  saving: boolean;
}

const ModelRowActions: React.FC<ModelRowProps> = ({ modelKey, model, isSystemView, saving, onEdit, onDelete }) => {
  const { t } = useTranslation();
  if (!isSystemView) {
    return (
      <Typography variant="body2" color="text.secondary">
        {t('configuration.models.workspaceActionsHelp', { defaultValue: 'Enable/disable only'})}
      </Typography>
    );
  }
  return (
    <Stack direction="row" spacing={1}>
      <Tooltip title={t('common.edit', { defaultValue: 'Edit' })}>
        <IconButton
          onClick={() => onEdit({ ...model, key: modelKey })}
          disabled={saving}
        >
          <EditIcon />
        </IconButton>
      </Tooltip>
      <Tooltip title={t('common.delete', { defaultValue: 'Delete' })}>
        <IconButton
          onClick={() => onDelete(modelKey)}
          disabled={saving}
        >
          <CloseIcon />
        </IconButton>
      </Tooltip>
    </Stack>
  );
};

const ModelRow: React.FC<ModelRowProps> = (props) => {
  const { t } = useTranslation();
  const { modelKey: key, model, saving, onToggle } = props;
  return (
    <TableRow>
      <TableCell>{key}</TableCell>
      <TableCell>{formatModelLabel(model.name)}</TableCell>
      <TableCell>{model.provider}</TableCell>
      <TableCell>
        <FormControlLabel
          control={
            <Switch
              checked={model.enabled}
              onChange={(e: React.ChangeEvent<HTMLInputElement>) => onToggle(key, e.target.checked)}
              disabled={saving}
            />
          }
          label={model.enabled ? t('configuration.models.enabled', { defaultValue: 'Enabled' }) : t('configuration.models.disabled', { defaultValue: 'Disabled' })}
        />
      </TableCell>
      <TableCell>
        <ModelRowActions {...props} />
      </TableCell>
    </TableRow>
  );
};

interface ModelsTableProps extends ModelRowHandlers {
  rows: [string, ModelConfig][];
  isSystemView: boolean;
  saving: boolean;
}

/** One row per model: key, label, provider, its on/off switch and (global view) edit/delete. */
export const ModelsTable: React.FC<ModelsTableProps> = ({ rows, ...rowProps }) => {
  const { t } = useTranslation();
  return (
    <TableContainer component={Paper}>
      <Table>
        <TableHead>
          <TableRow>
            <TableCell>{t('configuration.models.key', { defaultValue: 'Key' })}</TableCell>
            <TableCell>{t('configuration.models.name', { defaultValue: 'Name' })}</TableCell>
            <TableCell>{t('configuration.models.provider', { defaultValue: 'Provider' })}</TableCell>
            <TableCell>{t('configuration.models.status', { defaultValue: 'Status' })}</TableCell>
            <TableCell>{t('configuration.models.actions', { defaultValue: 'Actions' })}</TableCell>
          </TableRow>
        </TableHead>
        <TableBody>
          {rows.map(([key, model]) => (
            <ModelRow key={key} modelKey={key} model={model} {...rowProps} />
          ))}
        </TableBody>
      </Table>
    </TableContainer>
  );
};
