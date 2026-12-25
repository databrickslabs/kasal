import React from 'react';

import { STARTERS } from './chatStartersUtils';

const ChatStarters: React.FC<{ onPick: (text: string) => void }> = ({ onPick }) => (
  <div
    className="grid grid-cols-3 gap-2 w-full max-w-2xl mx-auto"
    role="group"
    aria-label="Start with"
    data-testid="chat-starters"
  >
    {STARTERS.map(({ label, prefill, icon: Icon }) => (
      <button
        key={label}
        type="button"
        onClick={() => onPick(prefill)}
        className="flex items-center gap-2 rounded-lg border !px-3 !py-2 text-xs text-left transition-colors hover:bg-[var(--bg-rail-hover)]"
        style={{
          backgroundColor: 'var(--bg-primary)',
          borderColor: 'var(--border-color)',
          color: 'var(--text-secondary)',
        }}
      >
        <Icon size={14} className="shrink-0" />
        <span className="truncate">{label}</span>
      </button>
    ))}
  </div>
);

export default ChatStarters;
