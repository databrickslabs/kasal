import React from 'react';
import { Alert, Box, IconButton, TextField, Tooltip, Typography } from '@mui/material';
import StorageIcon from '@mui/icons-material/Storage';
import LinkIcon from '@mui/icons-material/Link';
import ViewColumnIcon from '@mui/icons-material/ViewColumn';
import FunctionsIcon from '@mui/icons-material/Functions';
import CodeIcon from '@mui/icons-material/Code';
import EditIcon from '@mui/icons-material/Edit';
import EditOffIcon from '@mui/icons-material/EditOff';
import DownloadIcon from '@mui/icons-material/Download';
import type { MetricViewDef, UCMVResult, UCMVStats } from '../ucmvResultTypes';
import { SQLBlock, StatsChips, Section } from '../UCMVResultPrimitives';
import { FieldTable, JoinsTable } from '../UCMVFieldTables';
import { downloadViewYaml } from './ucmvDownloads';
import { isNonEmptyArray } from './ucmvResultUtils';
import type { ViewEdits } from './useUCMVEditing';

const sourceMSx = {
  m: 0,
  p: 1,
  fontFamily: 'monospace',
  fontSize: '0.75rem',
  whiteSpace: 'pre-wrap',
  wordBreak: 'break-word',
  bgcolor: 'action.hover',
  borderRadius: 1,
  maxHeight: 400,
  overflow: 'auto',
};

/** Source M (Power Query) — the FULL raw M the Source SQL was derived
    from, plus a warning for transformation steps that may not have made
    it into that SQL (filters, group-by, joins, …). */
const SourceMSection: React.FC<{ result: UCMVResult; selected: string }> = ({ result, selected }) => {
  const todos = result.source_transform_todos?.[selected];
  return (
    <Section
      title="Source M (Power Query)"
      icon={<StorageIcon fontSize="small" color="action" />}
      defaultExpanded={!result.sql[selected] || !!todos?.length}
    >
      {todos?.length ? (
        <Alert severity="warning" variant="outlined" sx={{ mb: 1 }}>
          <Typography variant="caption" sx={{ fontWeight: 600 }}>
            These Power Query steps are in the source M but may NOT be reflected in the Source SQL above — review:
          </Typography>
          <Box component="ul" sx={{ pl: 2, m: 0 }}>
            {todos.map((t) => (
              <li key={t}><Typography variant="caption">{t}</Typography></li>
            ))}
          </Box>
        </Alert>
      ) : null}
      <Box component="pre" sx={sourceMSx}>
        {result.source_mquery?.[selected]}
      </Box>
    </Section>
  );
};

/** Joins, dimensions and measures of the parsed view (each only when present). */
const ParsedViewSections: React.FC<{ parsed: MetricViewDef | null }> = ({ parsed }) => (
  <>
    {/* Joins */}
    {isNonEmptyArray(parsed?.joins) && (
      <Section
        title="Joins"
        icon={<LinkIcon fontSize="small" color="action" />}
        count={parsed.joins.length}
        defaultExpanded
      >
        <JoinsTable joins={parsed.joins} />
      </Section>
    )}

    {/* Dimensions */}
    {isNonEmptyArray(parsed?.dimensions) && (
      <Section
        title="Dimensions"
        icon={<ViewColumnIcon fontSize="small" color="action" />}
        count={parsed.dimensions.length}
        defaultExpanded
      >
        <FieldTable fields={parsed.dimensions} />
      </Section>
    )}

    {/* Measures */}
    {isNonEmptyArray(parsed?.measures) && (
      <Section
        title="Measures"
        icon={<FunctionsIcon fontSize="small" color="action" />}
        count={parsed.measures.length}
        defaultExpanded
      >
        <FieldTable fields={parsed.measures} showFormat />
      </Section>
    )}
  </>
);

/** Start editing the view's YAML, or discard its draft. */
const EditToggle: React.FC<{ edits: ViewEdits }> = ({ edits }) => {
  const { isEditing, selected } = edits;
  return (
    <Tooltip title={isEditing ? 'Discard edits for this view' : 'Edit YAML'}>
      <IconButton
        size="small"
        onClick={(e) => {
          e.stopPropagation();
          if (isEditing) edits.handleCancelEdit(selected);
          else edits.handleStartEdit(selected);
        }}
      >
        {isEditing ? <EditOffIcon fontSize="small" /> : <EditIcon fontSize="small" />}
      </IconButton>
    </Tooltip>
  );
};

const YamlEditor: React.FC<{ edits: ViewEdits }> = ({ edits }) => {
  const { selected, yamlErrors } = edits;
  return (
    <Box sx={{ p: 1 }}>
      <TextField
        fullWidth
        multiline
        minRows={10}
        maxRows={30}
        value={edits.editingYaml[selected]}
        onChange={(e) => edits.handleYamlChange(selected, e.target.value)}
        error={!!yamlErrors[selected]}
        InputProps={{
          sx: { fontFamily: 'monospace', fontSize: '0.8rem', lineHeight: 1.5 },
        }}
      />
      {yamlErrors[selected] && (
        <Alert severity="error" sx={{ mt: 1 }}>
          {yamlErrors[selected]}
        </Alert>
      )}
    </Box>
  );
};

/** Editable YAML / Raw YAML */
const YamlSection: React.FC<{ currentYaml: string; edits: ViewEdits; editable: boolean }> = ({
  currentYaml, edits, editable,
}) => (
  <Section
    title={edits.isEditing ? 'Edit YAML' : 'Raw YAML'}
    icon={<CodeIcon fontSize="small" color="action" />}
    defaultExpanded={edits.isEditing}
    action={editable ? <EditToggle edits={edits} /> : undefined}
  >
    {edits.isEditing ? <YamlEditor edits={edits} /> : <SQLBlock code={currentYaml} language="yaml" />}
  </Section>
);

export interface UCMVViewDetailProps {
  result: UCMVResult;
  edits: ViewEdits;
  editable: boolean;
  viewStats: UCMVStats | null;
  parsed: MetricViewDef | null;
  currentYaml: string;
}

/** Detail pane of the selected view: stats, source SQL / M, joins, fields and its YAML. */
const UCMVViewDetail: React.FC<UCMVViewDetailProps> = ({ result, edits, editable, viewStats, parsed, currentYaml }) => {
  const { selected } = edits;
  return (
    <Box sx={{ flexGrow: 1, overflow: 'auto', display: 'flex', flexDirection: 'column', gap: 1 }}>
      {/* Per-view header with stats and download */}
      <Box display="flex" alignItems="center" gap={1} mb={0.5}>
        {viewStats && <StatsChips stats={viewStats} />}
        <Tooltip title={`Download ${selected} YAML`}>
          <IconButton size="small" onClick={() => downloadViewYaml(selected, result.yaml[selected])}>
            <DownloadIcon fontSize="small" />
          </IconButton>
        </Tooltip>
      </Box>

      {/* Source SQL */}
      {result.sql[selected] && (
        <Section
          title="Source SQL"
          icon={<StorageIcon fontSize="small" color="action" />}
          defaultExpanded
        >
          <SQLBlock code={result.sql[selected]} />
        </Section>
      )}

      {result.source_mquery?.[selected] && <SourceMSection result={result} selected={selected} />}

      <ParsedViewSections parsed={parsed} />

      {currentYaml && <YamlSection currentYaml={currentYaml} edits={edits} editable={editable} />}
    </Box>
  );
};

export default UCMVViewDetail;
