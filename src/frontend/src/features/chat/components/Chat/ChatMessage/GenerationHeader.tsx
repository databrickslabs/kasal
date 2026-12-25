import React from 'react';
import type { SaveState } from './useSaveCrew';

interface GenerationHeaderProps {
  agentCount: number;
  taskCount: number;
  canSave: boolean;
  saveState: SaveState;
  savedName: string;
  onSave: (overwrite?: boolean) => void;
}

/** Header: agent/task count + subtle "save to catalog" bookmark. */
export const GenerationHeader: React.FC<GenerationHeaderProps> = (props) => {
  const { agentCount, taskCount, canSave } = props;
  return (
    <div className="flex items-center justify-between px-1">
      {agentCount > 0 || taskCount > 0 ? (
        <div
          className="text-[10px] font-semibold uppercase tracking-wider"
          style={{ color: 'var(--text-muted)' }}
        >
          {[
            agentCount > 0 ? `${agentCount} Agent${agentCount > 1 ? 's' : ''}` : '',
            taskCount > 0 ? `${taskCount} Task${taskCount > 1 ? 's' : ''}` : '',
          ].filter(Boolean).join(' · ')}
        </div>
      ) : <span />}

      {canSave && <SaveCrewControls {...props} />}
    </div>
  );
};

const SaveCrewControls: React.FC<Omit<GenerationHeaderProps, 'agentCount' | 'taskCount' | 'canSave'>> = ({
  saveState,
  savedName,
  onSave,
}) => (
  <div className="flex items-center gap-1.5">
    {saveState === 'saved' && (
      <span className="text-[10px]" style={{ color: 'var(--text-muted)' }}>
        Saved “{savedName}” to catalog
      </span>
    )}
    {saveState === 'exists' && (
      <span className="text-[10px] flex items-center gap-1.5" style={{ color: 'var(--text-muted)' }}>
        Already in catalog
        <button
          type="button"
          onClick={() => onSave(true)}
          className="font-medium transition-opacity hover:opacity-70"
          style={{ color: 'var(--accent)' }}
        >
          Overwrite
        </button>
      </span>
    )}
    {saveState === 'error' && (
      <span className="text-[10px]" style={{ color: 'var(--bad, #fb7185)' }}>
        Couldn’t save — try again
      </span>
    )}
    <button
      type="button"
      onClick={() => onSave()}
      disabled={saveState === 'saving' || saveState === 'saved'}
      title={saveState === 'saved' ? 'Saved to catalog' : 'Save this crew to the catalog'}
      aria-label={saveState === 'saved' ? 'Saved to catalog' : 'Save crew to catalog'}
      className="w-6 h-6 rounded-md flex items-center justify-center transition-colors hover:opacity-70 disabled:cursor-default"
      style={{ color: saveState === 'saved' ? 'var(--accent)' : 'var(--text-muted)' }}
    >
      {saveState === 'saving' ? (
        <div
          className="w-3.5 h-3.5 rounded-full border-2 border-t-transparent animate-spin"
          style={{ borderColor: 'var(--border-color)', borderTopColor: 'var(--accent)' }}
        />
      ) : (
        <svg
          className="w-4 h-4"
          viewBox="0 0 24 24"
          fill={saveState === 'saved' ? 'currentColor' : 'none'}
          stroke="currentColor"
          strokeWidth={2}
        >
          <path strokeLinecap="round" strokeLinejoin="round" d="M17.593 3.322c1.1.128 1.907 1.077 1.907 2.185V21L12 17.25 4.5 21V5.507c0-1.108.806-2.057 1.907-2.185a48.507 48.507 0 0111.186 0z" />
        </svg>
      )}
    </button>
  </div>
);
