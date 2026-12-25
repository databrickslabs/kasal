/**
 * Connection, identity, catalog/schema and free-text sections of the Genie
 * Space Generator selector.
 */

import React, { useState } from 'react';
import {
  Box,
  Typography,
  TextField,
  Accordion,
  AccordionSummary,
  AccordionDetails,
  Button,
  Alert,
  Select,
  MenuItem,
  FormControl,
  InputLabel,
  CircularProgress,
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import { filterBySearch, type GenieSpaceConfig } from './genieSpaceModel';
import type { GenieConnection } from './useGenieSpaceState';

export interface GenieFieldProps {
  value: GenieSpaceConfig;
  onField: (field: keyof GenieSpaceConfig, fieldValue: string) => void;
  disabled: boolean;
}

/** One collapsible selector section with a bold title. */
export const GenieAccordion: React.FC<{
  title: React.ReactNode;
  defaultExpanded?: boolean;
  children: React.ReactNode;
}> = ({ title, defaultExpanded, children }) => (
  <Accordion defaultExpanded={defaultExpanded}>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography variant="subtitle2" sx={{ fontWeight: 600 }}>{title}</Typography>
    </AccordionSummary>
    <AccordionDetails>{children}</AccordionDetails>
  </Accordion>
);

export const GenieConnectionSection: React.FC<GenieFieldProps & { connection: GenieConnection }> = ({
  value,
  onField,
  disabled,
  connection
}) => {
  const { warehouses, connectLoading, connectError, handleConnect } = connection;
  return (
    <GenieAccordion title="Connection" defaultExpanded>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
        <Box sx={{ display: 'flex', gap: 1, alignItems: 'flex-start' }}>
          <TextField
            label="Workspace URL (optional)"
            value={value.databricks_host || ''}
            onChange={(e) => onField('databricks_host', e.target.value)}
            disabled={disabled}
            fullWidth
            helperText="Override workspace URL. Leave blank to use Kasal Settings / DATABRICKS_HOST."
            size="small"
            placeholder="https://adb-123456789.7.azuredatabricks.net"
          />
          <Button
            variant="contained"
            size="small"
            onClick={handleConnect}
            disabled={disabled || connectLoading}
            sx={{ mt: 0.5, minWidth: 100, whiteSpace: 'nowrap' }}
          >
            {connectLoading ? <CircularProgress size={16} color="inherit" /> : 'Connect'}
          </Button>
        </Box>
        {connectError && <Alert severity="error" variant="outlined">{connectError}</Alert>}
        <FormControl fullWidth size="small">
          <InputLabel>Warehouse</InputLabel>
          <Select
            label="Warehouse"
            value={value.warehouse_id || ''}
            onChange={(e) => onField('warehouse_id', e.target.value)}
            disabled={disabled}
          >
            {warehouses.length === 0 && value.warehouse_id && (
              <MenuItem value={value.warehouse_id}>{value.warehouse_id}</MenuItem>
            )}
            {warehouses.map((w) => (
              <MenuItem key={w.id} value={w.id}>{w.name} ({w.id})</MenuItem>
            ))}
          </Select>
        </FormControl>
        {warehouses.length === 0 && !value.warehouse_id && (
          <Typography variant="caption" color="text.secondary">
            Enter workspace URL and click Connect to populate the warehouse list, or type the ID directly after connecting.
          </Typography>
        )}
      </Box>
    </GenieAccordion>
  );
};

export const GenieIdentitySection: React.FC<GenieFieldProps> = ({ value, onField, disabled }) => (
  <GenieAccordion title="Space Identity" defaultExpanded>
    <TextField
      label="Space Title"
      value={value.space_title || ''}
      onChange={(e) => onField('space_title', e.target.value)}
      disabled={disabled}
      required
      fullWidth
      helperText="Display name for the Genie space"
      size="small"
    />
  </GenieAccordion>
);

interface SearchableSelectProps {
  label: string;
  value: string;
  options: readonly string[];
  onChange: (selected: string) => void;
  disabled: boolean;
  searchPlaceholder: string;
  startAdornment?: React.ReactNode;
}

/** A Select whose menu starts with a filter box; keeps the current value listed before options load. */
const SearchableSelect: React.FC<SearchableSelectProps> = ({
  label,
  value,
  options,
  onChange,
  disabled,
  searchPlaceholder,
  startAdornment
}) => {
  const [search, setSearch] = useState('');
  const matches = filterBySearch(options, search);
  return (
    <FormControl fullWidth size="small">
      <InputLabel>{label}</InputLabel>
      <Select
        label={label}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        disabled={disabled}
        startAdornment={startAdornment}
        onClose={() => setSearch('')}
        MenuProps={{ autoFocus: false }}
      >
        <MenuItem
          disableRipple
          onKeyDown={(e) => e.stopPropagation()}
          sx={{ p: 1, '&:hover': { background: 'transparent' }, cursor: 'default' }}
        >
          <TextField
            size="small"
            fullWidth
            placeholder={searchPlaceholder}
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            autoFocus
            onClick={(e) => e.stopPropagation()}
          />
        </MenuItem>
        {options.length === 0 && value && !search && (
          <MenuItem value={value}>{value}</MenuItem>
        )}
        {matches.map((option) => (
          <MenuItem key={option} value={option}>{option}</MenuItem>
        ))}
        {options.length > 0 && search && matches.length === 0 && (
          <MenuItem disabled>No matches</MenuItem>
        )}
      </Select>
    </FormControl>
  );
};

export const GenieCatalogSchemaSection: React.FC<GenieFieldProps & { connection: GenieConnection }> = ({
  value,
  onField,
  disabled,
  connection
}) => {
  const { catalogs, schemas, schemaLoading, handleCatalogChange } = connection;
  return (
    <GenieAccordion title={<>Catalog &amp; Schema</>} defaultExpanded>
      <Box sx={{ display: 'flex', gap: 2 }}>
        <SearchableSelect
          label="Catalog *"
          value={value.catalog || ''}
          options={catalogs}
          onChange={handleCatalogChange}
          disabled={disabled}
          searchPlaceholder="Search catalogs…"
        />
        <SearchableSelect
          label="Schema *"
          value={value.schema_name || ''}
          options={schemas}
          onChange={(schema) => onField('schema_name', schema)}
          disabled={disabled || schemaLoading}
          searchPlaceholder="Search schemas…"
          startAdornment={schemaLoading ? <CircularProgress size={14} sx={{ mr: 1 }} /> : undefined}
        />
      </Box>
      {(catalogs.length === 0 || schemas.length === 0) && (
        <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
          Connect to workspace above to auto-populate dropdowns.
        </Typography>
      )}
    </GenieAccordion>
  );
};

export const GenieTablesSection: React.FC<GenieFieldProps> = ({ value, onField, disabled }) => (
  <GenieAccordion title="Tables" defaultExpanded>
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      <Alert severity="info" variant="outlined">
        <Typography variant="caption">
          Metric views deployed by the UCMV Generator are added automatically from the flow output.
          Add extra dimension or lookup tables below.
        </Typography>
      </Alert>
      <TextField
        label="Additional Tables"
        value={value.additional_tables || ''}
        onChange={(e) => onField('additional_tables', e.target.value)}
        disabled={disabled}
        fullWidth
        multiline
        minRows={3}
        helperText="One fully-qualified table name per line, e.g. my_catalog.my_schema.dim_customer"
        size="small"
        placeholder="my_catalog.my_schema.dim_customer&#10;my_catalog.my_schema.dim_date"
      />
    </Box>
  </GenieAccordion>
);

export const GenieInstructionsSection: React.FC<GenieFieldProps> = ({ value, onField, disabled }) => (
  <GenieAccordion title={<>Instructions &amp; Sample Questions</>} defaultExpanded>
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      <TextField
        label="Text Instructions"
        value={value.text_instructions || ''}
        onChange={(e) => onField('text_instructions', e.target.value)}
        disabled={disabled}
        fullWidth
        multiline
        minRows={4}
        helperText="General instructions for the Genie space (data descriptions, business rules, etc.)"
        size="small"
        placeholder="This space contains sales KPIs for the EMEA region. Revenue figures are in EUR..."
      />
      <TextField
        label="Sample Questions"
        value={value.sample_questions || ''}
        onChange={(e) => onField('sample_questions', e.target.value)}
        disabled={disabled}
        fullWidth
        multiline
        minRows={3}
        helperText="One question per line. These appear as suggestions to users."
        size="small"
        placeholder="What was total revenue last month?&#10;Show top 10 customers by order count&#10;How does Q3 compare to Q2?"
      />
    </Box>
  </GenieAccordion>
);

export const GenieToolInfo: React.FC = () => (
  <Alert severity="info" variant="outlined" sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      What this tool does:
    </Typography>
    <Typography variant="caption">
      Deploys a Genie Space on top of UC Metric Views generated by the UCMV Generator tool.
      The space is idempotent — running again PATCHes the existing space rather than creating a duplicate.
    </Typography>
  </Alert>
);
