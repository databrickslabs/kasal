import React from 'react';
import { Box, Chip, Tooltip, Typography } from '@mui/material';
import Button from '@mui/material/Button';
import StorageIcon from '@mui/icons-material/Storage';
import DownloadIcon from '@mui/icons-material/Download';
import SaveIcon from '@mui/icons-material/Save';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import type { UCMVResult } from '../ucmvResultTypes';
import {
  downloadAllMappings,
  downloadAllSql,
  downloadAllYamls,
  downloadJson,
  downloadScopeCsv,
} from './ucmvDownloads';
import { hasEntries, isNonEmptyArray, scopeTooltip, type AggregateStats } from './ucmvResultUtils';
import type { UCMVSaveState } from './useUCMVEditing';

const DownloadButton: React.FC<{ label: string; onClick: () => void }> = ({ label, onClick }) => (
  <Button
    size="small"
    variant="outlined"
    startIcon={<DownloadIcon />}
    onClick={onClick}
  >
    {label}
  </Button>
);

/** A download button with an explanatory tooltip, shown only when `show`. */
const OptionalDownload: React.FC<{ show: boolean; title: string; label: string; onClick: () => void }> = ({
  show, title, label, onClick,
}) => {
  if (!show) return null;
  return (
    <Tooltip title={title}>
      <Button
        size="small"
        variant="outlined"
        startIcon={<DownloadIcon />}
        onClick={onClick}
      >
        {label}
      </Button>
    </Tooltip>
  );
};

const saveLabel = (save: UCMVSaveState): string => {
  if (save.isSaving) return 'Saving…';
  return save.saveSuccess ? 'Saved' : 'Save Changes';
};

const SaveButton: React.FC<{ save: UCMVSaveState }> = ({ save }) => (
  <Button
    size="small"
    variant="contained"
    color={save.saveSuccess ? 'success' : 'primary'}
    startIcon={save.saveSuccess ? <CheckCircleIcon /> : <SaveIcon />}
    onClick={save.handleSave}
    disabled={save.isSaving}
  >
    {saveLabel(save)}
  </Button>
);

/** Every artifact download the run offers: YAML, SQL, and the optional DAX / mapping / scope / M-Query. */
const DownloadButtons: React.FC<{ result: UCMVResult; viewNames: string[] }> = ({ result, viewNames }) => {
  const scopeCsv = result.report_scope?.csv || '';
  return (
    <>
      <DownloadButton label="Download YAMLs" onClick={() => downloadAllYamls(viewNames, result.yaml)} />
      <DownloadButton label="Download SQL" onClick={() => downloadAllSql(viewNames, result.sql)} />
      <OptionalDownload
        show={isNonEmptyArray(result.measures_with_dax)}
        title="Download the original DAX measure expressions as JSON"
        label="Download DAX"
        onClick={() => downloadJson(result.measures_with_dax as unknown[], 'original_dax_measures.json')}
      />
      <OptionalDownload
        show={hasEntries(result.pbi_ucmv_mapping)}
        title="Download the deterministic PBI<->UCMV measure mapping draft (one file per view) for the KPI-reconciliation pipeline"
        label="Download Mapping"
        onClick={() => downloadAllMappings(result.pbi_ucmv_mapping)}
      />
      <OptionalDownload
        show={Boolean(scopeCsv)}
        title={scopeTooltip(result.report_scope?.kasal_gaps)}
        label="Download Scope"
        onClick={() => downloadScopeCsv(scopeCsv)}
      />
      <OptionalDownload
        show={isNonEmptyArray(result.mquery_raw)}
        title="Download the original M-Query source as JSON"
        label="Download M-Query"
        onClick={() => downloadJson(result.mquery_raw as unknown[], 'original_mquery.json')}
      />
    </>
  );
};

export interface UCMVResultHeaderProps {
  result: UCMVResult;
  viewNames: string[];
  stats: AggregateStats;
  /** Editable and edited: show the "edited" chip (and Save, when there is an onSave). */
  showEdited: boolean;
  canSave: boolean;
  save: UCMVSaveState;
}

/** Title, aggregate counts, the save button and the downloads. */
const UCMVResultHeader: React.FC<UCMVResultHeaderProps> = ({ result, viewNames, stats, showEdited, canSave, save }) => (
  <Box display="flex" alignItems="center" gap={1.5} mb={1.5} flexWrap="wrap">
    <StorageIcon color="primary" />
    <Typography variant="h6" sx={{ fontWeight: 600 }}>
      UC Metric View Results
    </Typography>
    <Chip size="small" label={`${stats.activeViews} views`} />
    <Chip size="small" label={`${stats.totalMeasures} measures`} variant="outlined" />
    <Chip size="small" label={`${stats.totalDims} dimensions`} variant="outlined" />
    {showEdited && (
      <Chip size="small" label="edited" color="warning" variant="filled" />
    )}
    <Box sx={{ ml: 'auto', display: 'flex', gap: 1 }}>
      {showEdited && canSave && <SaveButton save={save} />}
      <DownloadButtons result={result} viewNames={viewNames} />
    </Box>
  </Box>
);

export default UCMVResultHeader;
