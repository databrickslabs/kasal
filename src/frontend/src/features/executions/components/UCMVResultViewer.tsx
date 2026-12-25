/**
 * UCMVResultViewer — Structured display for UC Metric View Builder output.
 *
 * Detects the UCMV result shape ({ yaml, sql, stats, migration_report? })
 * and renders each metric view with collapsible sections for source SQL,
 * joins, dimensions, measures, deploy SQL, and raw YAML.
 *
 * Supports an optional edit mode where the Raw YAML section becomes editable
 * and changes are propagated via `onResultChange`.
 */
import React, { useMemo } from 'react';
import { Alert, Box, Chip, Divider, Snackbar, Typography } from '@mui/material';
import FunctionsIcon from '@mui/icons-material/Functions';
import DescriptionIcon from '@mui/icons-material/Description';
import ReactMarkdown from 'react-markdown';
import remarkGfm from 'remark-gfm';
import {
  NonTranspiledPanel,
  untranslatableKey,
} from './NonTranspiledPanel';
// Re-export the panel's public contract so consumers/tests can import it from here.
export { untranslatableKey };
export type { UntranslatableItem, ReviewAnnotation, ReviewStatus } from './NonTranspiledPanel';
import rehypeSanitize from 'rehype-sanitize';
import { safeImageComponents } from '../../../shared/a2ui/lib/markdown';
import type { UCMVStats, UCMVResult, FallbackExtractRow, UCMVResultViewerProps } from './ucmvResultTypes';
import { StatsChips, Section } from './UCMVResultPrimitives';
import UCMVReviewOverview from './UCMVReviewOverview';
import UCMVResultHeader from './ucmvResult/UCMVResultHeader';
import UCMVNotices from './ucmvResult/UCMVNotices';
import UCMVFallbackExtract from './ucmvResult/UCMVFallbackExtract';
import UCMVViewSidebar from './ucmvResult/UCMVViewSidebar';
import UCMVViewDetail from './ucmvResult/UCMVViewDetail';
import { aggregateViewStats, hasEntries, parseMetricView, statsForView } from './ucmvResult/ucmvResultUtils';
import { useReviewAnnotations, useUCMVSave, useViewEdits, type UCMVSaveState } from './ucmvResult/useUCMVEditing';
export type { UCMVResult, FallbackExtractRow } from './ucmvResultTypes';


/* ------------------------------------------------------------------ */
/*  Detection helper (exported for consumers)                          */
/* ------------------------------------------------------------------ */

// eslint-disable-next-line react-refresh/only-export-components
export function isUCMVResult(value: unknown): value is UCMVResult {
  if (typeof value !== 'object' || value === null) return false;
  const obj = value as Record<string, unknown>;
  return (
    typeof obj.yaml === 'object' &&
    obj.yaml !== null &&
    typeof obj.sql === 'object' &&
    obj.sql !== null &&
    typeof obj.stats === 'object' &&
    obj.stats !== null
  );
}

/* ------------------------------------------------------------------ */
/*  Run-level sections                                                 */
/* ------------------------------------------------------------------ */

/** Migration Report (collapsible), rendered as sanitized markdown. */
const MigrationReport: React.FC<{ report: string }> = ({ report }) => (
  <Section
    title="Migration Report"
    icon={<DescriptionIcon fontSize="small" color="action" />}
    defaultExpanded={false}
  >
    <Box sx={{ p: 2, '& table': { borderCollapse: 'collapse', width: '100%' }, '& th, & td': { border: '1px solid', borderColor: 'divider', px: 1, py: 0.5, fontSize: '0.8rem' } }}>
      <ReactMarkdown remarkPlugins={[remarkGfm]} rehypePlugins={[rehypeSanitize]} components={safeImageComponents}>
        {report}
      </ReactMarkdown>
    </Box>
  </Section>
);

/** Review overview of a verify-numbers run, the migration report and the not-transpiled review. */
const ReviewSections: React.FC<{
  result: UCMVResult;
  editable: boolean;
  review: ReturnType<typeof useReviewAnnotations>;
}> = ({ result, editable, review }) => (
  <>
    {/* Review overview of a verify-numbers run: where every view stands */}
    {hasEntries(result.review_overview) && (
      <Section
        title="Review: measures per view"
        icon={<FunctionsIcon fontSize="small" color="action" />}
        defaultExpanded
      >
        <UCMVReviewOverview
          overview={result.review_overview!}
          summary={result.review_summary}
          barPct={result.review_bar_pct}
          csv={result.review_csv}
          headline={result.review_headline}
        />
      </Section>
    )}

    {result.migration_report && <MigrationReport report={result.migration_report} />}

    {/* Not transpiled — non-emitted measures for review + triage annotation */}
    {review.untranslatableItems.length > 0 && (
      <Section
        title="Not transpiled"
        icon={<DescriptionIcon fontSize="small" color="warning" />}
        defaultExpanded={false}
        action={
          <Chip
            size="small"
            color="warning"
            variant="outlined"
            label={`${review.untranslatableItems.length} not transpiled`}
          />
        }
      >
        <Box sx={{ p: 1.5 }}>
          <NonTranspiledPanel
            items={review.untranslatableItems}
            review={review.reviewAnnotations}
            editable={editable}
            onReviewChange={review.handleReviewChange}
          />
        </Box>
      </Section>
    )}
  </>
);

/** Global stats footer and the save feedback snackbars. */
const ViewerFooter: React.FC<{ stats: UCMVResult['stats']; save: UCMVSaveState }> = ({ stats, save }) => (
  <>
    {stats && 'coverage_pct' in (stats as Record<string, unknown>) && (
      <>
        <Divider sx={{ mt: 1 }} />
        <Box display="flex" alignItems="center" gap={1} pt={1}>
          <Typography variant="caption" color="text.secondary" fontWeight={600}>
            Overall:
          </Typography>
          <StatsChips stats={stats as UCMVStats} />
        </Box>
      </>
    )}

    {/* Save feedback */}
    <Snackbar open={save.saveSuccess} autoHideDuration={3000} onClose={() => save.setSaveSuccess(false)}
      anchorOrigin={{ vertical: 'bottom', horizontal: 'center' }}>
      <Alert severity="success" variant="filled" sx={{ width: '100%' }}>
        Changes saved to database
      </Alert>
    </Snackbar>
    <Snackbar open={!!save.saveError} autoHideDuration={5000} onClose={() => save.setSaveError(null)}
      anchorOrigin={{ vertical: 'bottom', horizontal: 'center' }}>
      <Alert severity="error" variant="filled" sx={{ width: '100%' }}>
        Save failed: {save.saveError}
      </Alert>
    </Snackbar>
  </>
);

/* ------------------------------------------------------------------ */
/*  Main component                                                     */
/* ------------------------------------------------------------------ */

const UCMVResultViewer: React.FC<UCMVResultViewerProps> = ({ result, editable = false, onResultChange, onSave }) => {
  const viewNames = useMemo(() => Object.keys(result.yaml).sort(), [result.yaml]);
  const fallbackRows = useMemo<FallbackExtractRow[]>(
    () => (Array.isArray(result.fallback_extract) ? result.fallback_extract : []),
    [result.fallback_extract],
  );
  const edits = useViewEdits(result, viewNames, onResultChange);
  const { selected, editingYaml, removedViews } = edits;
  const save = useUCMVSave(onSave, edits.buildEditedResult);
  const review = useReviewAnnotations(result, onResultChange);

  // The "live" YAML for the selected view — draft if editing, else original
  const currentYaml = editingYaml[selected] ?? result.yaml[selected] ?? '';
  // Parse the selected YAML (use draft if editing)
  const parsed = useMemo(() => parseMetricView(currentYaml), [currentYaml]);
  const viewStats = useMemo(() => statsForView(result.stats, selected), [result.stats, selected]);
  const aggregateStats = useMemo(
    () => aggregateViewStats(viewNames, result.yaml, editingYaml, removedViews),
    [result.yaml, editingYaml, removedViews, viewNames],
  );
  const sourceLayerEntries = useMemo(
    () => (result.source_layer_ddl ? Object.entries(result.source_layer_ddl) : []),
    [result.source_layer_ddl],
  );

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 400 }}>
      <UCMVResultHeader
        result={result} viewNames={viewNames} stats={aggregateStats}
        showEdited={editable && edits.hasEdits} canSave={Boolean(onSave)} save={save}
      />
      <UCMVNotices result={result} sourceLayerEntries={sourceLayerEntries} />
      <ReviewSections result={result} editable={editable} review={review} />

      <Divider sx={{ my: 1 }} />

      {viewNames.length === 0 && fallbackRows.length > 0 && <UCMVFallbackExtract rows={fallbackRows} />}

      {/* Body: sidebar + detail */}
      {viewNames.length > 0 && (
        <Box sx={{ display: 'flex', flexGrow: 1, minHeight: 0, gap: 1 }}>
          <UCMVViewSidebar viewNames={viewNames} edits={edits} editable={editable} />
          <UCMVViewDetail
            result={result} edits={edits} editable={editable}
            viewStats={viewStats} parsed={parsed} currentYaml={currentYaml}
          />
        </Box>
      )}

      <ViewerFooter stats={result.stats} save={save} />
    </Box>
  );
};

export default UCMVResultViewer;
