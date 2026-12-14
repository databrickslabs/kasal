import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, waitFor, within } from '@testing-library/react';
import { ConverterDashboard } from './ConverterDashboard';
import { ConverterService } from '../../../api/tools/ConverterService';

vi.mock('../../../api/tools/ConverterService', () => ({
  ConverterService: {
    listHistory: vi.fn(),
    getStatistics: vi.fn(),
    getHistory: vi.fn(),
    listJobs: vi.fn(),
    listConfigurations: vi.fn(),
  },
}));
vi.mock('react-hot-toast', () => ({ default: { error: vi.fn(), success: vi.fn() } }));

const svc = vi.mocked(ConverterService);
const row = {
  id: 7,
  source_format: 'powerbi',
  target_format: 'uc_metrics',
  status: 'success',
  created_at: '2026-01-01T00:00:00',
};

beforeEach(() => {
  vi.clearAllMocks();
  svc.listHistory.mockResolvedValue({ history: [row], total: 1, limit: 100, offset: 0 } as never);
  svc.getStatistics.mockResolvedValue({
    total_conversions: 1,
    successful: 1,
    failed: 0,
    success_rate: 100,
    average_execution_time_ms: 0,
    popular_conversions: [],
    period_days: 30,
  } as never);
});

describe('ConverterDashboard — history', () => {
  it('lists history without output payloads and reads the viewed row in full', async () => {
    svc.getHistory.mockResolvedValue({ ...row, output_data: { yaml: 'FULL-OUTPUT' } } as never);
    render(<ConverterDashboard />);

    await waitFor(() => expect(screen.getByText('7')).toBeInTheDocument());
    expect(svc.listHistory).toHaveBeenCalledWith({ limit: 100, include_output_data: false });
    expect(svc.getHistory).not.toHaveBeenCalled();

    const cells = screen.getByText('7').closest('tr')!;
    fireEvent.click(within(cells).getByRole('button'));

    await waitFor(() => expect(screen.getByText(/FULL-OUTPUT/)).toBeInTheDocument());
    expect(svc.getHistory).toHaveBeenCalledTimes(1);
    expect(svc.getHistory).toHaveBeenCalledWith(7);
  });
});
