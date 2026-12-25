/**
 * BIArtifactsView — restores the downloadable, reviewable BI artifacts on the
 * results page.
 *
 * A completed BI-migration run persists a `{text, a2ui}` envelope, so the results
 * page renders the A2UI dashboard (stat tiles + PDF) and the structured viewers
 * (UCMVResultViewer / ConfigGenResultView) — which carry the YAML/SQL/JSON
 * downloads and the config review — never trigger. The real artifacts are in
 * conversion_history keyed by execution_id (reliable since the handoff fix), so
 * this fetches them by job_id and renders those viewers above the dashboard.
 *
 * Renders nothing when the run has no BI artifacts, so it is inert for every
 * other kind of run.
 */
import React, { useEffect, useMemo, useState } from 'react';
import { Box, Divider, Typography } from '@mui/material';
import { ConverterService } from '../../../api/tools/ConverterService';
import UCMVResultViewer, { type UCMVResult } from './UCMVResultViewer';
import ConfigGenResultView from './ConfigGenResultView';
import type { UntranslatableItem } from './NonTranspiledPanel';

/** Persisted mapping rows are JSON from the backend; keep them only when they are a list. */
const asUntranslatableItems = (value: unknown): UntranslatableItem[] | undefined =>
  Array.isArray(value) ? (value as UntranslatableItem[]) : undefined;


interface BIArtifactsViewProps {
  jobId: string;
}

/** The UCMV output keys UCMVResultViewer and the mapping download read. */
const UCMV_OUTPUT_FIELDS = [
  'yaml',
  'sql',
  'stats',
  'untranslatable_items',
  'pbi_ucmv_mapping',
  'live_connections',
  'source_layer_ddl',
  'pbi_only_ingestion_tasks',
  'pbi_validation',
];

/** The pipeline-config output keys ConfigGenResultView reads. */
const CONFIG_OUTPUT_FIELDS = ['proposed_config', 'measures_json', 'mquery_json', 'relationships_json'];

const BIArtifactsView: React.FC<BIArtifactsViewProps> = ({ jobId }) => {
  const [ucmv, setUcmv] = useState<UCMVResult | null>(null);
  const [config, setConfig] = useState<Record<string, unknown> | null>(null);

  useEffect(() => {
    if (!jobId) return;
    let cancelled = false;
    (async () => {
      try {
        // Each lookup returns one row with only the fields the viewers read.
        // Newest UC Metric View record that actually carries YAML, and the newest
        // Pipeline Config record (its input_data measures are the fallback).
        const [ucmvRec, cfgRec] = await Promise.all([
          ConverterService.getLatestHistoryWithOutput({
            execution_id: jobId,
            target_format: 'uc_metrics',
            has_output: ['yaml'],
            output_fields: UCMV_OUTPUT_FIELDS,
            include_input_data: false,
          }),
          ConverterService.getLatestHistoryWithOutput({
            execution_id: jobId,
            target_format: 'pipeline_config',
            output_fields: CONFIG_OUTPUT_FIELDS,
            input_fields: ['measures'],
          }),
        ]);
        if (cancelled) return;
        if (ucmvRec?.output_data?.yaml) {
          setUcmv({
            yaml: ucmvRec.output_data.yaml as Record<string, string>,
            sql: (ucmvRec.output_data.sql as Record<string, string>) ?? {},
            stats: (ucmvRec.output_data.stats as Record<string, never>) ?? {},
            untranslatable_items: asUntranslatableItems(ucmvRec.output_data.untranslatable_items),
            // Persisted alongside yaml/sql (uc_metric_view_generator_tool
            // output_data.pbi_ucmv_mapping) — carry it through so the
            // "Download Mapping" button renders at the builder/gate step, not
            // only when the viewer holds the live in-session tool result.
            pbi_ucmv_mapping: ucmvRec.output_data.pbi_ucmv_mapping as
              | Record<string, string>
              | undefined,
            // Live-connection flag (which semantic model/table to parse) —
            // persisted in output_data; carry it so the UI note shows at the gate.
            live_connections: ucmvRec.output_data.live_connections as
              | Record<string, { server: string; database: string; table: string }>
              | undefined,
            // Source layer DDL — CREATE VIEW per PBI table.
            source_layer_ddl: ucmvRec.output_data.source_layer_ddl as
              | Record<string, { ddl: string; todo_steps: string[]; error: string | null }>
              | undefined,
            // PBI-only ingestion tasks (Excel/SharePoint/Web/typed tables).
            pbi_only_ingestion_tasks: ucmvRec.output_data.pbi_only_ingestion_tasks as
              | Array<{
                  table: string;
                  uc_target: string;
                  kind: string;
                  source_description: string;
                  recommended_approach: string;
                  snapshot_loader_stub: string;
                }>
              | undefined,
            // Validation loop outcome.
            pbi_validation: ucmvRec.output_data.pbi_validation as
              | {
                  status: 'skipped' | 'ran' | 'error';
                  reason?: string;
                  candidate_views?: string[];
                  views?: Record<string, string>;
                }
              | undefined,
          });
        }
        if (cfgRec) {
          setConfig({
            proposed_config: cfgRec.output_data?.proposed_config,
            // config-gen persists the extracted measures (with DAX) in input_data.
            measures_json: cfgRec.output_data?.measures_json ?? cfgRec.input_data?.measures,
            mquery_json: cfgRec.output_data?.mquery_json,
            relationships_json: cfgRec.output_data?.relationships_json,
            summary: cfgRec.output_summary,
          });
        }
      } catch {
        /* no BI artifacts / fetch failed — render nothing, leave the normal view */
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [jobId]);

  const hasConfig = useMemo(
    () => !!config && (config.proposed_config != null || config.measures_json != null),
    [config],
  );

  if (!ucmv && !hasConfig) return null;

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2, mb: 2 }}>
      <Typography variant="overline" color="text.secondary" sx={{ fontWeight: 700 }}>
        Downloadable artifacts
      </Typography>
      {hasConfig && config && <ConfigGenResultView cfg={config} jobId={jobId} />}
      {ucmv && hasConfig && <Divider flexItem />}
      {ucmv && <UCMVResultViewer result={ucmv} />}
      <Divider flexItem sx={{ mt: 1 }} />
    </Box>
  );
};

export default BIArtifactsView;
