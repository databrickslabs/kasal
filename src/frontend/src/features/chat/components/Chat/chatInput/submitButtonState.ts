/**
 * The composer's submit button: Stop while this session's run executes, Run
 * when a catalog crew/flow is loaded and the input is empty, Send otherwise —
 * and what it shows, says and allows in each case.
 */

export interface SubmitButtonInput {
  value: string;
  pendingRunLabel?: string;
  /** isExecuting with a stop handler: the button stops the run. */
  stopMode: boolean;
  isStopping: boolean;
  isExecuting: boolean;
  isGenerating: boolean;
  disabled: boolean;
  isUploading: boolean;
  sending: boolean;
}

export type SubmitAction = 'stop' | 'run' | 'send';
export type SubmitIcon = 'stop' | 'spinner' | 'run' | 'send';

export interface SubmitButtonState {
  action: SubmitAction;
  disabled: boolean;
  title?: string;
  ariaLabel: string;
  color: string;
  icon: SubmitIcon;
}

const ACTIVE_COLOR = 'var(--text-secondary)';
const MUTED_COLOR = 'var(--text-muted)';

/** A loaded catalog crew/flow runs from an empty, idle composer. */
function isRunMode(s: SubmitButtonInput): boolean {
  const idle = !s.isExecuting && !s.isGenerating && !s.disabled && !s.isUploading;
  return idle && !s.value.trim() && Boolean(s.pendingRunLabel);
}

function resolveAction(s: SubmitButtonInput): SubmitAction {
  if (s.stopMode) return 'stop';
  return isRunMode(s) ? 'run' : 'send';
}

function resolveDisabled(s: SubmitButtonInput, action: SubmitAction): boolean {
  if (action === 'stop') return s.isStopping;
  const busy = s.disabled || s.sending || s.isUploading || s.isGenerating || s.isExecuting;
  return busy || (!s.value.trim() && !s.pendingRunLabel);
}

function resolveTitle(s: SubmitButtonInput, action: SubmitAction): string | undefined {
  if (action === 'stop') return s.isStopping ? 'Stopping execution…' : 'Stop execution';
  if (s.isUploading) return 'Waiting for attachments to finish uploading…';
  if (s.sending) return 'Still sending your last message…';
  return action === 'run' ? `Run “${s.pendingRunLabel}”` : undefined;
}

function resolveAriaLabel(s: SubmitButtonInput, action: SubmitAction): string {
  if (action === 'stop') return s.isStopping ? 'Stopping execution' : 'Stop execution';
  return action === 'run' ? `Run ${s.pendingRunLabel}` : 'Send message';
}

function resolveColor(s: SubmitButtonInput, action: SubmitAction): string {
  if (action === 'stop') return ACTIVE_COLOR;
  if (s.disabled || s.isUploading || s.isGenerating || s.isExecuting) return MUTED_COLOR;
  return action === 'run' || s.value.trim() ? ACTIVE_COLOR : MUTED_COLOR;
}

function resolveIcon(s: SubmitButtonInput, action: SubmitAction): SubmitIcon {
  if (action === 'stop' && !s.isStopping) return 'stop';
  if (s.isStopping || s.disabled || s.sending || s.isUploading || s.isGenerating) return 'spinner';
  return action === 'run' ? 'run' : 'send';
}

export function resolveSubmitButton(s: SubmitButtonInput): SubmitButtonState {
  const action = resolveAction(s);
  return {
    action,
    disabled: resolveDisabled(s, action),
    title: resolveTitle(s, action),
    ariaLabel: resolveAriaLabel(s, action),
    color: resolveColor(s, action),
    icon: resolveIcon(s, action),
  };
}
