import React from 'react';
import {
  Typography,
  Box,
  Button,
  CircularProgress,
  TextField,
  InputAdornment,
  Paper,
  FormControl,
  InputLabel,
  Select,
  MenuItem,
  SelectChangeEvent,
  ButtonGroup,
  Stack,
} from '@mui/material';
import SearchIcon from '@mui/icons-material/Search';
import AddIcon from '@mui/icons-material/Add';
import PowerSettingsNewIcon from '@mui/icons-material/PowerSettingsNew';
import PowerOffIcon from '@mui/icons-material/PowerOff';
import { useTranslation } from 'react-i18next';

export const ModelsLoadingView: React.FC = () => (
  <Box sx={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: 200 }}>
    <CircularProgress />
    <Typography variant="body2" sx={{ ml: 2 }}>
      Loading models...
    </Typography>
  </Box>
);

export const ModelsHeader: React.FC<{ isSystemView: boolean; saving: boolean; onAdd: () => void }> = ({
  isSystemView,
  saving,
  onAdd,
}) => {
  const { t } = useTranslation();
  return (
    <Box data-settings-toolbar sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
      <Typography data-settings-page-title variant="h4" component="h1">
        {isSystemView
          ? t('configuration.models.globalTitle', { defaultValue: 'Global Models (System Admin)' })
          : t('configuration.models.workspaceTitle', { defaultValue: 'Teamspace Models' })}
      </Typography>
      {isSystemView && (
        <Button
          variant="contained"
          startIcon={<AddIcon />}
          onClick={onAdd}
          disabled={saving}
        >
          {t('configuration.models.add', { defaultValue: 'Add Model' })}
        </Button>
      )}
    </Box>
  );
};

interface ProviderFilterProps {
  providerFilter: string;
  setProviderFilter: (provider: string) => void;
  uniqueProviders: string[];
  setSearchTerm: (term: string) => void;
}

const ProviderFilterControls: React.FC<ProviderFilterProps> = ({
  providerFilter,
  setProviderFilter,
  uniqueProviders,
  setSearchTerm,
}) => {
  const { t } = useTranslation();
  return (
    <>
      <FormControl sx={{ minWidth: 220 }} size="small">
        <InputLabel>{t('configuration.models.provider', { defaultValue: 'Provider' })}</InputLabel>
        <Select
          label={t('configuration.models.provider', { defaultValue: 'Provider' })}
          value={providerFilter}
          onChange={(e: SelectChangeEvent<string>) => setProviderFilter(e.target.value)}
        >
          <MenuItem value="all">{t('common.all', { defaultValue: 'All' })}</MenuItem>
          {uniqueProviders.map((p) => (
            <MenuItem key={p} value={p}>{p}</MenuItem>
          ))}
        </Select>
      </FormControl>

      <Button
        variant="text"
        size="small"
        onClick={() => {
          setSearchTerm('');
          setProviderFilter('all');
        }}
        sx={{ whiteSpace: 'nowrap' }}
      >
        {t('common.clearFilters', { defaultValue: 'Clear filters' })}
      </Button>
    </>
  );
};

interface FilterBarProps extends ProviderFilterProps {
  isSystemView: boolean;
  searchTerm: string;
}

/** Model search plus, in the global view, the provider filter. */
export const ModelsFilterBar: React.FC<FilterBarProps> = ({ isSystemView, searchTerm, ...providerProps }) => {
  const { t } = useTranslation();
  return (
    <Paper sx={{ p: 2 }}>
      <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2} alignItems={{ xs: 'stretch', sm: 'center' }}>
        <TextField
          fullWidth
          variant="outlined"
          placeholder={t('configuration.models.search', { defaultValue: 'Search models...' })}
          value={searchTerm}
          onChange={(e: React.ChangeEvent<HTMLInputElement>) => providerProps.setSearchTerm(e.target.value)}
          InputProps={{
            startAdornment: (
              <InputAdornment position="start">
                <SearchIcon />
              </InputAdornment>
            ),
          }}
        />

        {isSystemView && <ProviderFilterControls {...providerProps} />}
      </Stack>
    </Paper>
  );
};

export const BulkToggleBar: React.FC<{ saving: boolean; onEnableAll: () => void; onDisableAll: () => void }> = ({
  saving,
  onEnableAll,
  onDisableAll,
}) => {
  const { t } = useTranslation();
  return (
    <Box sx={{ display: 'flex', justifyContent: 'flex-end', mt: 2 }}>
      <ButtonGroup variant="outlined" size="small">
        <Button
          startIcon={<PowerSettingsNewIcon />}
          onClick={onEnableAll}
          disabled={saving}
          color="success"
        >
          {t('configuration.models.enableAll')}
        </Button>
        <Button
          startIcon={<PowerOffIcon />}
          onClick={onDisableAll}
          disabled={saving}
          color="error"
        >
          {t('configuration.models.disableAll')}
        </Button>
      </ButtonGroup>
    </Box>
  );
};
