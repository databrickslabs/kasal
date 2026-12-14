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

const mockListHistory = vi.fn();
const mockGetHistory = vi.fn();
vi.mock('../../../api/tools/ConverterService', () => ({
  ConverterService: {
    listHistory: (...args: unknown[]) => mockListHistory(...args),
    getHistory: (...args: unknown[]) => mockGetHistory(...args),
    // Mirrors the real helper: the lean list is read row by row by id.
    firstHistoryWithOutput: async (
      rows: Array<{ id: number }>,
      accept: (output: Record<string, unknown>) => boolean,
    ) => {
      for (const row of rows) {
        const full = await mockGetHistory(row.id);
        if (full?.output_data && accept(full.output_data)) return full;
      }
      return undefined;
    },
  },
}));

import BIArtifactsView from './BIArtifactsView';

const ucmvRecord = (extra: Record<string, unknown>) => ({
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
  mockGetHistory.mockImplementation(async (id: number) => ({ id, ...(mockFull.get(id) ?? {}) }));
});

// Full records by id: the lean list carries none of the output.
const mockFull = new Map<number, Record<string, unknown>>();
const listed = (rec: ReturnType<typeof ucmvRecord>) => {
  mockFull.set(rec.id, rec);
  return { history: [{ id: rec.id, target_format: rec.target_format, created_at: rec.created_at }] };
};

describe('BIArtifactsView — PBI<->UCMV mapping download', () => {
  it('renders the Download Mapping button when the record carries pbi_ucmv_mapping', async () => {
    mockListHistory.mockResolvedValue(
      listed(
        ucmvRecord({
          pbi_ucmv_mapping: {
            mv_otc: '# mv_otc.mapping_candidates.yml\nbinding:\n  ucmv: mv_otc\n',
          },
        }),
      ),
    );
    render(<BIArtifactsView jobId="run-1" />);
    expect(mockListHistory).toHaveBeenCalledWith(expect.objectContaining({ include_output_data: false }));
    // The button is Tooltip-wrapped (its accessible name becomes the tooltip
    // text), so match the visible label rather than the role name.
    expect(await screen.findByText('Download Mapping')).toBeInTheDocument();
  });

  it('omits the Download Mapping button when no mapping was persisted', async () => {
    mockListHistory.mockResolvedValue(listed(ucmvRecord({})));
    render(<BIArtifactsView jobId="run-2" />);
    // The YAML viewer renders (proves the fetch resolved), but no mapping button.
    await waitFor(() => expect(screen.getByText('UC Metric View Results')).toBeInTheDocument());
    expect(screen.queryByText('Download Mapping')).not.toBeInTheDocument();
  });
});
