import { describe, it, expect, vi } from 'vitest';
import { handleCommandMenuKey, historyStep, type CommandMenuControls } from './composerKeys';

const keyEvent = (key: string) => ({ key, shiftKey: false, preventDefault: vi.fn() });

function menu(count: number, start: number) {
  let index = start;
  const controls: CommandMenuControls = {
    count,
    setSelectedIndex: (next) => { index = typeof next === 'function' ? next(index) : next; },
    selectHighlighted: vi.fn(),
    close: vi.fn(),
  };
  return { controls, index: () => index };
}

describe('handleCommandMenuKey', () => {
  it('moves the highlight with the arrows, wrapping at both ends', () => {
    const m = menu(3, 2);
    const down = keyEvent('ArrowDown');
    expect(handleCommandMenuKey(down, m.controls)).toBe(true);
    expect(down.preventDefault).toHaveBeenCalled();
    expect(m.index()).toBe(0);
    handleCommandMenuKey(keyEvent('ArrowUp'), m.controls);
    expect(m.index()).toBe(2);
    handleCommandMenuKey(keyEvent('ArrowUp'), m.controls);
    expect(m.index()).toBe(1);
    handleCommandMenuKey(keyEvent('ArrowDown'), m.controls);
    expect(m.index()).toBe(2);
  });

  it('inserts the highlighted command on Tab or Enter, and closes on Escape without preventing it', () => {
    const m = menu(2, 0);
    handleCommandMenuKey(keyEvent('Tab'), m.controls);
    handleCommandMenuKey(keyEvent('Enter'), m.controls);
    expect(m.controls.selectHighlighted).toHaveBeenCalledTimes(2);
    const esc = keyEvent('Escape');
    expect(handleCommandMenuKey(esc, m.controls)).toBe(true);
    expect(m.controls.close).toHaveBeenCalled();
    expect(esc.preventDefault).not.toHaveBeenCalled();
  });

  it('leaves other keys to the composer', () => {
    const e = keyEvent('a');
    expect(handleCommandMenuKey(e, menu(2, 0).controls)).toBe(false);
    expect(e.preventDefault).not.toHaveBeenCalled();
  });
});

describe('historyStep', () => {
  const history = ['first', 'second', 'third'];

  it('starts from the newest entry on ArrowUp from an empty box, then walks back to the oldest', () => {
    expect(historyStep('ArrowUp', '', history, -1)).toEqual({ index: 2, value: 'third' });
    expect(historyStep('ArrowUp', 'third', history, 2)).toEqual({ index: 1, value: 'second' });
    expect(historyStep('ArrowUp', 'first', history, 0)).toEqual({ index: 0, value: 'first' });
  });

  it('walks forward on ArrowDown and leaves history with an empty box past the newest', () => {
    expect(historyStep('ArrowDown', 'second', history, 1)).toEqual({ index: 2, value: 'third' });
    expect(historyStep('ArrowDown', 'third', history, 2)).toEqual({ index: -1, value: '' });
  });

  it('does nothing with no history, typed text, no active index, or another key', () => {
    expect(historyStep('ArrowUp', '', [], -1)).toBeNull();
    expect(historyStep('ArrowUp', 'draft', history, -1)).toBeNull();
    expect(historyStep('ArrowDown', '', history, -1)).toBeNull();
    expect(historyStep('Enter', '', history, 1)).toBeNull();
  });
});
