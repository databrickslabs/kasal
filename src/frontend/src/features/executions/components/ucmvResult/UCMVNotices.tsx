import React from 'react';
import {
  Accordion,
  AccordionDetails,
  AccordionSummary,
  Alert,
  Box,
  Chip,
  Typography,
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import CodeIcon from '@mui/icons-material/Code';
import type { UCMVResult } from '../ucmvResultTypes';
import { CopyButton, SQLBlock, Section } from '../UCMVResultPrimitives';
import { hasEntries, isNonEmptyArray, sourceLayerTitle, validationChipColor } from './ucmvResultUtils';

type LiveConnections = NonNullable<UCMVResult['live_connections']>;
type IngestionTask = NonNullable<UCMVResult['pbi_only_ingestion_tasks']>[number];
type SourceLayerEntry = NonNullable<UCMVResult['source_layer_ddl']>[string];
type Validation = NonNullable<UCMVResult['pbi_validation']>;

const mono = { fontFamily: 'monospace' };

/** Live-connection note: these views are backed by a live connection to a
    semantic model, so the transpiler can't resolve them — tell the team
    which model/table to parse. */
const LiveConnectionsAlert: React.FC<{ connections: LiveConnections }> = ({ connections }) => (
  <Alert severity="warning" sx={{ mb: 1.5 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      Live connection to a semantic model — parse the upstream model to complete these
    </Typography>
    <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 0.75 }}>
      These view(s) are sourced from a live connection (AnalysisServices.Database), not a
      warehouse table, so their measures/columns can't be resolved here. Parse the semantic
      model below to finish the mapping.
    </Typography>
    <Box component="ul" sx={{ m: 0, pl: 2.5, fontSize: '0.8rem' }}>
      {Object.entries(connections).map(([view, lc]) => (
        <li key={view}>
          <Box component="span" sx={{ ...mono, fontWeight: 600 }}>{view}</Box>
          {' → semantic model '}
          <Box component="span" sx={mono}>{lc.database}</Box>
          {' (table '}
          <Box component="span" sx={mono}>{lc.table}</Box>
          {', server '}
          <Box component="span" sx={mono}>{lc.server}</Box>
          {')'}
        </li>
      ))}
    </Box>
  </Alert>
);

const SnapshotLoaderStub: React.FC<{ stub: string }> = ({ stub }) => (
  <Accordion
    defaultExpanded={false}
    disableGutters
    variant="outlined"
    sx={{ mt: 0.5, '&:before': { display: 'none' } }}
  >
    <AccordionSummary
      expandIcon={<ExpandMoreIcon sx={{ fontSize: 14 }} />}
      sx={{ minHeight: 28, '& .MuiAccordionSummary-content': { my: 0.5 } }}
    >
      <Box display="flex" alignItems="center" gap={0.5}>
        <Typography variant="caption">Snapshot loader stub</Typography>
        <Box onClick={(e) => e.stopPropagation()}>
          <CopyButton content={stub} />
        </Box>
      </Box>
    </AccordionSummary>
    <AccordionDetails sx={{ p: 0 }}>
      <SQLBlock code={stub} language="python" />
    </AccordionDetails>
  </Accordion>
);

const IngestionTaskEntry: React.FC<{ task: IngestionTask }> = ({ task }) => (
  <Box>
    <Box display="flex" alignItems="center" gap={0.75} flexWrap="wrap" mb={0.25}>
      <Typography variant="caption" fontFamily="monospace" fontWeight={600}>
        {task.table}
      </Typography>
      <Typography variant="caption" color="text.secondary">→</Typography>
      <Chip
        size="small"
        label={task.kind}
        color="warning"
        variant="outlined"
        sx={{ height: 18, fontSize: '0.7rem' }}
      />
      {task.uc_target && (
        <Typography variant="caption" color="text.secondary" fontFamily="monospace">
          {task.uc_target}
        </Typography>
      )}
    </Box>
    {task.recommended_approach && (
      <Typography variant="caption" sx={{ display: 'block', mb: 0.25 }}>
        {task.recommended_approach}
      </Typography>
    )}
    {task.snapshot_loader_stub && <SnapshotLoaderStub stub={task.snapshot_loader_stub} />}
  </Box>
);

/** PBI-only ingestion tasks: tables sourced from non-SQL files that need
    a snapshot ingestion pipeline before their metric views can run. */
const IngestionTasksAlert: React.FC<{ tasks: IngestionTask[] }> = ({ tasks }) => (
  <Alert severity="warning" sx={{ mb: 1.5 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      PBI-only tables need ingestion ({tasks.length})
    </Typography>
    <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 0.75 }}>
      These tables are sourced from non-SQL files (Excel, SharePoint, Web, or typed data)
      and require a snapshot ingestion pipeline before the metric views can read them.
    </Typography>
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1.5 }}>
      {tasks.map((task) => <IngestionTaskEntry key={task.table} task={task} />)}
    </Box>
  </Alert>
);

const SourceLayerItem: React.FC<{ tableName: string; entry: SourceLayerEntry }> = ({ tableName, entry }) => (
  <Box>
    <Box display="flex" alignItems="center" gap={1} mb={0.5}>
      <Typography
        variant="body2"
        fontFamily="monospace"
        fontWeight={600}
        sx={{ flexGrow: 1 }}
      >
        {tableName}
      </Typography>
      {entry.error && (
        <Chip
          size="small"
          color="error"
          label={entry.error}
          variant="outlined"
          sx={{ maxWidth: 260, fontSize: '0.7rem', height: 20 }}
        />
      )}
      <CopyButton content={entry.ddl} />
    </Box>
    <SQLBlock code={entry.ddl} />
    {isNonEmptyArray(entry.todo_steps) && (
      <Alert severity="warning" sx={{ mt: 0.75 }}>
        <Typography variant="caption" sx={{ fontWeight: 600, display: 'block', mb: 0.5 }}>
          TODO steps:
        </Typography>
        <Box component="ul" sx={{ m: 0, pl: 2 }}>
          {entry.todo_steps.map((step, i) => (
            <li key={i}>
              <Typography variant="caption">{step}</Typography>
            </li>
          ))}
        </Box>
      </Alert>
    )}
  </Box>
);

/** Source layer DDL: CREATE VIEW per PBI table — the base views that
    metric views read from. Each entry shows DDL, an optional copy button,
    TODO steps (if any manual work remains), and an error chip on failure. */
const SourceLayerSection: React.FC<{ entries: Array<[string, SourceLayerEntry]> }> = ({ entries }) => (
  <Section
    title={sourceLayerTitle(entries.length)}
    icon={<CodeIcon fontSize="small" color="action" />}
    defaultExpanded={false}
  >
    <Box sx={{ p: 1.5, display: 'flex', flexDirection: 'column', gap: 2 }}>
      {entries.map(([tableName, entry]) => (
        <SourceLayerItem key={tableName} tableName={tableName} entry={entry} />
      ))}
    </Box>
  </Section>
);

/** Validation status: compact chip row + optional per-view result list. */
const ValidationStatus: React.FC<{ validation: Validation }> = ({ validation }) => (
  <Box sx={{ mb: 1.5 }}>
    <Box display="flex" alignItems="center" gap={1} flexWrap="wrap">
      <Typography variant="caption" color="text.secondary" sx={{ fontWeight: 600 }}>
        Validation:
      </Typography>
      <Chip
        size="small"
        label={validation.status}
        color={validationChipColor(validation.status)}
        variant="outlined"
        sx={{ height: 20, fontSize: '0.75rem' }}
      />
      {validation.reason && (
        <Typography variant="caption" color="text.secondary">
          {validation.reason}
        </Typography>
      )}
    </Box>
    {hasEntries(validation.views) && (
      <Box component="ul" sx={{ m: 0, mt: 0.5, pl: 2.5 }}>
        {Object.entries(validation.views ?? {}).map(([view, detail]) => (
          <li key={view}>
            <Typography variant="caption">
              <Box component="span" fontFamily="monospace">{view}</Box>
              {': '}
              {detail}
            </Typography>
          </li>
        ))}
      </Box>
    )}
  </Box>
);

/** A loud one-line warning: a bold lead and the reason. */
const ReasonAlert: React.FC<{ severity: 'warning' | 'error'; lead: string; reason: string }> = ({ severity, lead, reason }) => (
  <Alert severity={severity} sx={{ mb: 1.5 }}>
    <strong>{lead}</strong>{' '}
    {reason}
  </Alert>
);

/**
 * The run-level notices above the views: live connections, ingestion tasks,
 * the source layer, skipped reconciliation, empty LLM translation, validation.
 */
const UCMVNotices: React.FC<{ result: UCMVResult; sourceLayerEntries: Array<[string, SourceLayerEntry]> }> = ({
  result, sourceLayerEntries,
}) => (
  <>
    {hasEntries(result.live_connections) && <LiveConnectionsAlert connections={result.live_connections!} />}
    {isNonEmptyArray(result.pbi_only_ingestion_tasks) && <IngestionTasksAlert tasks={result.pbi_only_ingestion_tasks} />}
    {sourceLayerEntries.length > 0 && <SourceLayerSection entries={sourceLayerEntries} />}

    {/* Reconciliation was requested but did not run — surface the reason loudly
        so a single-pass is never silent (e.g. reference_years not provided). */}
    {result.reconciliation_skipped && (
      <ReasonAlert severity="warning" lead="Power BI reconciliation did not run." reason={result.reconciliation_skipped} />
    )}

    {/* LLM translation was on but produced nothing — surface WHY (provider /
        throttle / timeout) instead of a silent empty result. */}
    {result.llm_translation_warning && (
      <ReasonAlert severity="error" lead="LLM translation produced no views." reason={result.llm_translation_warning} />
    )}

    {result.pbi_validation && <ValidationStatus validation={result.pbi_validation} />}
  </>
);

export default UCMVNotices;
