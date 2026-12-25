import type { Dispatch, SetStateAction } from 'react';

/**
 * The composer's keyboard: the slash-command list while it is open, Enter to
 * send, and terminal-style recall of earlier messages.
 */

/** The parts of a keyboard event the composer reads. */
export interface ComposerKeyEvent {
  key: string;
  shiftKey: boolean;
  preventDefault: () => void;
}

export interface CommandMenuControls {
  /** How many commands the open list shows (never 0 while it is open). */
  count: number;
  setSelectedIndex: Dispatch<SetStateAction<number>>;
  /** Insert the highlighted command. */
  selectHighlighted: () => void;
  close: () => void;
}

interface MenuKeyAction {
  preventDefault: boolean;
  run: (menu: CommandMenuControls) => void;
}

const COMMAND_MENU_KEYS = new Map<string, MenuKeyAction>([
  ['ArrowDown', {
    preventDefault: true,
    run: (m) => m.setSelectedIndex((prev) => (prev < m.count - 1 ? prev + 1 : 0)),
  }],
  ['ArrowUp', {
    preventDefault: true,
    run: (m) => m.setSelectedIndex((prev) => (prev > 0 ? prev - 1 : m.count - 1)),
  }],
  ['Tab', { preventDefault: true, run: (m) => m.selectHighlighted() }],
  ['Enter', { preventDefault: true, run: (m) => m.selectHighlighted() }],
  ['Escape', { preventDefault: false, run: (m) => m.close() }],
]);

/**
 * Handle a key while the command list is open: arrows move the highlight (with
 * wraparound), Tab/Enter insert the highlighted command, Escape closes the
 * list. Returns whether the key was the list's.
 */
export function handleCommandMenuKey(e: ComposerKeyEvent, menu: CommandMenuControls): boolean {
  const action = COMMAND_MENU_KEYS.get(e.key);
  if (!action) return false;
  if (action.preventDefault) e.preventDefault();
  action.run(menu);
  return true;
}

export interface HistoryStep {
  index: number;
  value: string;
}

/**
 * Where an arrow key moves through the sent-message history, or null when it
 * does not. ArrowUp works from an empty input, or keeps walking further back
 * while already navigating; ArrowDown walks forward and, past the newest
 * entry, leaves history with an empty input. `index` -1 means "not navigating".
 */
export function historyStep(key: string, value: string, history: string[], index: number): HistoryStep | null {
  if (history.length === 0) return null;
  if (key === 'ArrowUp' && (!value || index !== -1)) {
    const next = index === -1 ? history.length - 1 : Math.max(0, index - 1);
    return { index: next, value: history[next] };
  }
  if (key === 'ArrowDown' && index !== -1) {
    if (index >= history.length - 1) return { index: -1, value: '' };
    return { index: index + 1, value: history[index + 1] };
  }
  return null;
}
