/**
 * BIArtifactsView reconstructs the downloadable UCMV/config artifacts from
 * conversion_history at the builder/gate step. Regression guard: the PBI<->UCMV
 * mapping is persisted in output_data.pbi_ucmv_mapping and must be carried
 * through so UCMVResultViewer's "Download Mapping" button renders here — not
 * only when the viewer holds the live in-session tool result.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';

type Row = { id: number; target_format: string; created_at: string; output_data: Record<string, unknown> };
type Filter = {
  execution_id: string;
  target_format?: string;
  has_output?: string[];
  output_fields?: string[];
};

// The backend answers latest-with-output from its rows: newest matching row, with
// output_data cut to output_fields. Mirrors that contract for the viewer.
const mockRows: Row[] = [];
const mockLatest = vi.fn(async (filter: Filter) => {
  const matches = mockRows
    .filter((r) => !filter.target_format || r.target_format === filter.target_format)
    .filter((r) => !filter.has_output?.length || filter.has_output.some((k) => Boolean(r.output_data[k])))
    .sort((a, b) => (a.created_at < b.created_at ? 1 : -1));
  const hit = matches[0];
  if (!hit) return undefined;
  const fields = filter.output_fields;
  const output = fields
    ? Object.fromEntries(Object.entries(hit.output_data).filter(([k]) => fields.includes(k)))
    : hit.output_data;
  return { ...hit, output_data: output };
});

vi.mock('../../../api/tools/ConverterService', () => ({
  ConverterService: {
    getLatestHistoryWithOutput: (...args: unknown[]) => mockLatest(...(args as [Filter])),
  },
}));

import BIArtifactsView from './BIArtifactsView';

const ucmvRecord = (extra: Record<string, unknown>): Row => ({
  id: 7,
  target_format: 'uc_metrics',
  created_at: '2026-09-22T10:00:00Z',
  output_data: {
    yaml: { mv_otc: "version: '1.1'\nmeasures:\n  - name: a\n    expr: SUM(source.a)\n" },
    sql: {},
    stats: {},
    ...extra,
  },
});

beforeEach(() => {
  vi.clearAllMocks();
  mockRows.length = 0;
});

describe('BIArtifactsView — PBI<->UCMV mapping download', () => {
  it('renders the Download Mapping button when the record carries pbi_ucmv_mapping', async () => {
    mockRows.push(
      ucmvRecord({
        pbi_ucmv_mapping: {
          mv_otc: '# mv_otc.mapping_candidates.yml\nbinding:\n  ucmv: mv_otc\n',
        },
      }),
    );
    render(<BIArtifactsView jobId="run-1" />);
    expect(mockLatest).toHaveBeenCalledWith(
      expect.objectContaining({
        execution_id: 'run-1',
        target_format: 'uc_metrics',
        has_output: ['yaml'],
        output_fields: expect.arrayContaining(['yaml', 'pbi_ucmv_mapping']),
      }),
    );
    // The button is Tooltip-wrapped (its accessible name becomes the tooltip
    // text), so match the visible label rather than the role name.
    expect(await screen.findByText('Download Mapping')).toBeInTheDocument();
  });

  it('omits the Download Mapping button when no mapping was persisted', async () => {
    mockRows.push(ucmvRecord({}));
    render(<BIArtifactsView jobId="run-2" />);
    // The YAML viewer renders (proves the fetch resolved), but no mapping button.
    await waitFor(() => expect(screen.getByText('UC Metric View Results')).toBeInTheDocument());
    expect(screen.queryByText('Download Mapping')).not.toBeInTheDocument();
  });
});
