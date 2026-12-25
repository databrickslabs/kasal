import type { Run } from '../../../types/execution/run';

export function matchesRunFilter(run: Run, filter: RunFilter): boolean {
  const status = run.status?.toLowerCase();
  switch (filter) {
    case 'active': return ['running', 'in_progress', 'pending', 'queued', 'preparing', 'stopping'].includes(status);
    case 'completed': return status === 'completed';
    case 'attention': return ['failed', 'rejected', 'waiting_for_approval'].includes(status);
    case 'stopped': return ['stopped', 'cancelled'].includes(status);
    default: return true;
  }
}

export type RunFilter = 'all' | 'active' | 'completed' | 'attention' | 'stopped';
