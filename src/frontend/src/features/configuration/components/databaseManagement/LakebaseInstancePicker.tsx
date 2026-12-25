import { Autocomplete, Box, Button, Chip, CircularProgress, IconButton, TextField, Typography } from '@mui/material';
import { Refresh as RefreshIcon } from '@mui/icons-material';
import type { UIEvent } from 'react';
import { useDatabaseStore } from '../../../../store/databaseStore';
import { instanceChipColor } from './databaseManagementModel';
import type { LakebaseInstanceOption } from './databaseManagementTypes';
import type { LakebaseInstanceOptions } from './useLakebaseInstanceOptions';

const SEARCH_DEBOUNCE_MS = 300;

/** Shown when the instance list cannot be loaded: type the name instead. */
function ManualInstanceField({ instances }: { instances: LakebaseInstanceOptions }) {
  const { lakebaseConfig, setLakebaseConfig } = useDatabaseStore();
  return (
    <TextField
      fullWidth
      label="Instance Name"
      value={lakebaseConfig.instance_name}
      onChange={(e) => setLakebaseConfig({ ...lakebaseConfig, instance_name: e.target.value })}
      helperText={
        <Box component="span" sx={{ display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 0.5 }}>
          Could not load instances. Enter the name manually.
          <Button size="small" onClick={() => instances.loadLakebaseInstances('', 1)} sx={{ minWidth: 'auto', p: 0, textTransform: 'none' }}>
            Retry
          </Button>
        </Box>
      }
      placeholder="kasal-lakebase"
      required
    />
  );
}

function InstanceOptionContent({ option }: { option: LakebaseInstanceOption }) {
  return (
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
        {option.read_write_dns && (
          <Typography variant="caption" color="text.secondary" noWrap display="block">
            {option.read_write_dns}
          </Typography>
        )}
      </Box>
      <Chip
        label={option.state || 'UNKNOWN'}
        size="small"
        color={instanceChipColor(option.state)}
        sx={{ height: 20, fontSize: '0.7rem' }}
      />
    </Box>
  );
}

/** Debounced search: each typed change reloads page 1 after a short pause. */
function handleSearchInput(
  instances: LakebaseInstanceOptions,
  value: string,
  reason: string,
): void {
  instances.setInstanceSearch(value);
  if (reason === 'input') {
    if (instances.instanceSearchTimeout.current) clearTimeout(instances.instanceSearchTimeout.current);
    instances.instanceSearchTimeout.current = setTimeout(() => {
      instances.setInstancePage(1);
      instances.loadLakebaseInstances(value, 1);
    }, SEARCH_DEBOUNCE_MS);
  }
}

/** Loads the next page when the listbox is scrolled near its bottom. */
function loadNextPageOnScroll(event: UIEvent<HTMLElement>, instances: LakebaseInstanceOptions): void {
  const listbox = event.currentTarget;
  if (
    listbox.scrollTop + listbox.clientHeight >= listbox.scrollHeight - 20 &&
    instances.instanceHasMore &&
    !instances.loadingInstances
  ) {
    const nextPage = instances.instancePage + 1;
    instances.setInstancePage(nextPage);
    instances.loadLakebaseInstances(instances.instanceSearch, nextPage, true);
  }
}

function InstanceAutocomplete({ instances }: { instances: LakebaseInstanceOptions }) {
  const { lakebaseConfig, setLakebaseConfig } = useDatabaseStore();
  return (
    <Box sx={{ display: 'flex', gap: 1, alignItems: 'flex-start' }}>
      <Autocomplete
        fullWidth
        freeSolo
        options={instances.instances}
        getOptionLabel={(option) => typeof option === 'string' ? option : option.name}
        value={instances.instances.find(i => i.name === lakebaseConfig.instance_name) || null}
        inputValue={instances.instanceSearch}
        onInputChange={(_e, value, reason) => handleSearchInput(instances, value, reason)}
        onChange={(_e, value) => {
          if (value && typeof value !== 'string') {
            setLakebaseConfig({
              ...lakebaseConfig,
              instance_name: value.name,
              endpoint: value.read_write_dns || '',
              instance_status: value.read_write_dns ? 'READY' : 'NOT_CREATED',
            });
          }
        }}
        onOpen={() => {
          if (instances.instances.length === 0 && !instances.loadingInstances) {
            instances.loadLakebaseInstances('', 1);
          }
        }}
        loading={instances.loadingInstances}
        filterOptions={(x) => x}
        isOptionEqualToValue={(option, value) => option.name === value.name}
        ListboxProps={{
          onScroll: (event) => loadNextPageOnScroll(event, instances),
          style: { maxHeight: 300 },
        }}
        renderOption={(props, option) => (
          <li {...props} key={option.name}>
            <InstanceOptionContent option={option} />
          </li>
        )}
        renderInput={(params) => (
          <TextField
            {...params}
            label="Instance Name"
            placeholder="Search instances..."
            required
            InputProps={{
              ...params.InputProps,
              endAdornment: (
                <>
                  {instances.loadingInstances ? <CircularProgress size={18} /> : null}
                  {params.InputProps.endAdornment}
                </>
              ),
            }}
            helperText="Search instances or enter a name"
          />
        )}
      />
      <IconButton
        onClick={() => instances.loadLakebaseInstances('', 1)}
        disabled={instances.loadingInstances}
        title="Refresh instances"
        sx={{ mt: 1 }}
      >
        <RefreshIcon />
      </IconButton>
    </Box>
  );
}

/** Instance name input: a searchable list, or a plain field if the list failed to load. */
export function LakebaseInstancePicker({ instances }: { instances: LakebaseInstanceOptions }) {
  if (instances.instanceLoadError) {
    /* Fallback: show text field if API call fails */
    return <ManualInstanceField instances={instances} />;
  }
  return <InstanceAutocomplete instances={instances} />;
}
