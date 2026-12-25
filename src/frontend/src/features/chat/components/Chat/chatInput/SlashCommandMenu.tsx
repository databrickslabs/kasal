import React from 'react';
import type { SlashCommand } from './composerConfig';

interface SlashCommandMenuProps {
  commands: SlashCommand[];
  selectedIndex: number;
  onSelect: (command: string) => void;
  onHighlight: (index: number) => void;
}

/** The slash-command autocomplete above the composer. */
const SlashCommandMenu: React.FC<SlashCommandMenuProps> = ({ commands, selectedIndex, onSelect, onHighlight }) => (
  <div
    className="kasal-popover absolute bottom-full mb-2 left-4 right-4 rounded-xl overflow-hidden z-10 animate-slide-up"
    style={{
      backgroundColor: 'var(--bg-input)',
      border: '1px solid var(--border-color)',
    }}
  >
    <div className="px-3 py-2">
      <span
        className="text-[10px] font-semibold uppercase tracking-wider"
        style={{ color: 'var(--text-muted)' }}
      >
        Commands
      </span>
    </div>
    {/* Two aligned columns, read left to right: the command (plus the
        argument it expects) and what it does. Neutral text — --accent
        is the theme's alert red, not a highlight. */}
    {commands.map((cmd, i) => (
      <button
        key={cmd.command}
        onClick={() => onSelect(cmd.command)}
        className="w-full text-left !px-3 !py-1.5 text-sm flex items-baseline gap-4 transition-colors"
        style={{
          backgroundColor:
            i === selectedIndex ? 'var(--bg-active-chip)' : 'transparent',
        }}
        onMouseEnter={() => onHighlight(i)}
      >
        <span className="font-mono text-[13px] shrink-0 w-44 truncate">
          <span style={{ color: 'var(--text-primary)' }}>{cmd.command.trimEnd()}</span>
          {cmd.arg && (
            <span style={{ color: 'var(--text-muted)' }}> ‹{cmd.arg}›</span>
          )}
        </span>
        <span className="text-xs truncate" style={{ color: 'var(--text-secondary)' }}>
          {cmd.description}
        </span>
      </button>
    ))}
    <div
      className="px-3 py-1.5 text-[11px] border-t"
      style={{ color: 'var(--text-muted)', borderColor: 'var(--border-color)' }}
    >
      ↑↓ to choose · Tab or Enter to insert · Esc to close
    </div>
  </div>
);

export default SlashCommandMenu;
