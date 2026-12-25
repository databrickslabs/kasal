import React from 'react';
import {
  Autocomplete,
  Box,
  Button,
  Chip,
  CircularProgress,
  IconButton,
  TextField,
  Typography,
} from '@mui/material';
import type { AutocompleteRenderInputParams } from '@mui/material';
import { Refresh as RefreshIcon } from '@mui/icons-material';
import type { LakebaseController } from './useLakebaseMemory';
import type { LakebaseInstance } from './types';
import { instanceStateColor } from './memoryConfigMappers';

const renderInstanceOption = (props: React.HTMLAttributes<HTMLLIElement>, option: LakebaseInstance) => (
  <li {...props} key={option.name}>
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, width: '100%', py: 0.5 }}>
      <Box sx={{ flex: 1, minWidth: 0 }}>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
          <Typography variant="body2" noWrap>{option.name}</Typography>
          {option.type && (
            <Chip
              label={option.type === 'autoscaling' ? 'Auto' : 'Prov'}
              size="small"
              variant="outlined"
              color={option.type === 'autoscaling' ? 'primary' : 'default'}
              sx={{ height: 18, fontSize: '0.65rem', '& .MuiChip-label': { px: 0.5 } }}
            />
          )}
        </Box>
      </Box>
      <Chip
        label={option.state || 'UNKNOWN'}
        size="small"
        color={instanceStateColor(option.state)}
        sx={{ height: 20, fontSize: '0.7rem' }}
      />
    </Box>
  </li>
);

const renderInstanceInput = (params: AutocompleteRenderInputParams, loading: boolean, empty: boolean) => (
  <TextField
    {...params}
    size="small"
    label="Lakebase Instance"
    placeholder="Search instances..."
    required
    InputProps={{
      ...params.InputProps,
      endAdornment: (
        <>
          {loading ? <CircularProgress size={18} /> : null}
          {params.InputProps.endAdornment}
        </>
      ),
    }}
    helperText={
      empty && !loading
        ? 'No instances found. Create one in Database Management first.'
        : 'Search and select a Lakebase instance for memory storage'
    }
  />
);

/** Searchable, paged Lakebase instance picker. */
export const LakebaseInstanceAutocomplete: React.FC<{ lakebase: LakebaseController }> = ({ lakebase }) => {
  const {
    lakebaseConfig,
    lakebaseInstances,
    lakebaseInstancesLoading,
    instanceSearch,
    handleInstanceInput,
    handleInstanceOpen,
    handleListboxScroll,
    handleSelectInstance,
  } = lakebase;

  return (
    <Autocomplete
      fullWidth
      freeSolo
      options={lakebaseInstances}
      getOptionLabel={(option) => typeof option === 'string' ? option : option.name}
      value={
        lakebaseInstances.find(i => i.name === lakebaseConfig.instance_name)
        || (lakebaseConfig.instance_name || null)
      }
      inputValue={instanceSearch}
      onInputChange={(_e, value, reason) => handleInstanceInput(value, reason)}
      onChange={(_e, value) => {
        if (value && typeof value !== 'string') {
          handleSelectInstance(value.name);
        }
      }}
      onOpen={handleInstanceOpen}
      loading={lakebaseInstancesLoading}
      filterOptions={(x) => x}
      isOptionEqualToValue={(option, value) => option.name === value.name}
      ListboxProps={{
        onScroll: handleListboxScroll,
        style: { maxHeight: 300 },
      }}
      renderOption={renderInstanceOption}
      renderInput={(params) => renderInstanceInput(params, lakebaseInstancesLoading, lakebaseInstances.length === 0)}
    />
  );
};

/** Connection block: instance picker, refresh and connection test. */
export const LakebaseConnectionSection: React.FC<{ lakebase: LakebaseController }> = ({ lakebase }) => {
  const { lakebaseConfig, lakebaseLoading, lakebaseInstancesLoading, loadLakebaseInstances, handleTestConnection } = lakebase;

  return (
    <Box>
      <Typography variant="subtitle2" color="text.secondary" sx={{ mb: 1.5, textTransform: 'uppercase', fontSize: '0.7rem', letterSpacing: '0.08em' }}>
        Connection
      </Typography>
      <Box sx={{ display: 'flex', gap: 1, alignItems: 'flex-start' }}>
        <LakebaseInstanceAutocomplete lakebase={lakebase} />
        <IconButton
          size="small"
          onClick={() => loadLakebaseInstances('', 1)}
          disabled={lakebaseInstancesLoading}
          sx={{ mt: '8px' }}
        >
          <RefreshIcon fontSize="small" />
        </IconButton>
        <Button
          variant="outlined"
          size="small"
          startIcon={lakebaseLoading ? <CircularProgress size={14} /> : undefined}
          disabled={lakebaseLoading || !lakebaseConfig.instance_name}
          onClick={handleTestConnection}
          sx={{ mt: '4px', minWidth: 'auto', px: 1.5, whiteSpace: 'nowrap' }}
        >
          Test Connection
        </Button>
      </Box>
    </Box>
  );
};
