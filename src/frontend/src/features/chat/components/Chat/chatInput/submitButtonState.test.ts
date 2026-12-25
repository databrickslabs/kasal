import { describe, it, expect } from 'vitest';
import { resolveSubmitButton, type SubmitButtonInput } from './submitButtonState';

const idle: SubmitButtonInput = {
  value: '', stopMode: false, isStopping: false, isExecuting: false,
  isGenerating: false, disabled: false, isUploading: false, sending: false,
};

describe('resolveSubmitButton — Send', () => {
  it('is disabled and muted with nothing typed and nothing to run', () => {
    expect(resolveSubmitButton(idle)).toEqual({
      action: 'send', disabled: true, title: undefined, ariaLabel: 'Send message',
      color: 'var(--text-muted)', icon: 'send',
    });
  });

  it('is enabled and active once something is typed', () => {
    const s = resolveSubmitButton({ ...idle, value: 'hi' });
    expect(s).toMatchObject({ action: 'send', disabled: false, color: 'var(--text-secondary)', icon: 'send' });
  });

  it('waits, with a reason, while uploading or still sending', () => {
    expect(resolveSubmitButton({ ...idle, value: 'hi', isUploading: true })).toMatchObject({
      disabled: true, title: 'Waiting for attachments to finish uploading…', icon: 'spinner', color: 'var(--text-muted)',
    });
    expect(resolveSubmitButton({ ...idle, value: 'hi', sending: true })).toMatchObject({
      disabled: true, title: 'Still sending your last message…', icon: 'spinner', color: 'var(--text-secondary)',
    });
  });

  it('spins while generating or disabled, and is muted while executing without a stop handler', () => {
    expect(resolveSubmitButton({ ...idle, value: 'hi', isGenerating: true }).icon).toBe('spinner');
    expect(resolveSubmitButton({ ...idle, value: 'hi', disabled: true }).icon).toBe('spinner');
    expect(resolveSubmitButton({ ...idle, value: 'hi', isExecuting: true })).toMatchObject({
      action: 'send', disabled: true, icon: 'send', color: 'var(--text-muted)',
    });
  });
});

describe('resolveSubmitButton — Run and Stop', () => {
  it('runs a loaded crew from an empty, idle composer', () => {
    expect(resolveSubmitButton({ ...idle, pendingRunLabel: 'Sales crew' })).toEqual({
      action: 'run', disabled: false, title: 'Run “Sales crew”', ariaLabel: 'Run Sales crew',
      color: 'var(--text-secondary)', icon: 'run',
    });
    // Typed text wins: the button sends it.
    expect(resolveSubmitButton({ ...idle, value: 'hi', pendingRunLabel: 'Sales crew' }).action).toBe('send');
  });

  it('becomes Stop while this session executes, and spins while stopping', () => {
    expect(resolveSubmitButton({ ...idle, stopMode: true, isExecuting: true, disabled: true })).toEqual({
      action: 'stop', disabled: false, title: 'Stop execution', ariaLabel: 'Stop execution',
      color: 'var(--text-secondary)', icon: 'stop',
    });
    expect(resolveSubmitButton({ ...idle, stopMode: true, isExecuting: true, isStopping: true })).toMatchObject({
      action: 'stop', disabled: true, title: 'Stopping execution…', ariaLabel: 'Stopping execution', icon: 'spinner',
    });
  });

  it('keeps spinning when the run ends while a stop is still in flight', () => {
    expect(resolveSubmitButton({ ...idle, isStopping: true, value: 'hi' })).toMatchObject({ action: 'send', icon: 'spinner' });
  });
});
