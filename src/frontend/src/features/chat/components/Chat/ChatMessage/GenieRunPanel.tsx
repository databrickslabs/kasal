import React from 'react';
import GenieSpaceSelector from '../../Cards/GenieSpaceSelector';

interface GenieRunPanelProps {
  selectedSpaceId: string;
  ran: boolean;
  onSelectSpace: (spaceId: string) => void;
  onRun: () => void;
}

/** Genie Space selector + Run. Genie crews aren't auto-run; the user picks a space then runs. */
export const GenieRunPanel: React.FC<GenieRunPanelProps> = ({ selectedSpaceId, ran, onSelectSpace, onRun }) => (
  <div className="pt-1 space-y-2">
    <GenieSpaceSelector value={selectedSpaceId} onChange={onSelectSpace} />
    <button
      type="button"
      onClick={onRun}
      // Button is disabled until a space is chosen and after it runs,
      // so a fired click always has a space and hasn't run yet.
      disabled={!selectedSpaceId || ran}
      className="w-full flex items-center justify-center gap-2 rounded-lg px-3 py-2 text-sm font-medium transition-all hover:opacity-80 disabled:opacity-50 disabled:cursor-not-allowed"
      style={{ backgroundColor: 'var(--bg-secondary)', color: 'var(--text-secondary)', border: '1px solid var(--border-color)' }}
    >
      <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 24 24">
        <path d="M8 5v14l11-7z" />
      </svg>
      {ran ? 'Running…' : selectedSpaceId ? 'Run crew' : 'Select a Genie space to run'}
    </button>
  </div>
);
