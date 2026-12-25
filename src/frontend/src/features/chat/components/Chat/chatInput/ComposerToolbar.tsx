import React from 'react';
import ComposerMenu from '../ComposerMenu';
import { PlayIcon, SendArrowIcon, SparkleIcon, Spinner, StopIcon } from './composerIcons';
import type { SubmitAction, SubmitButtonState, SubmitIcon } from './submitButtonState';

const SUBMIT_ICONS: Record<SubmitIcon, React.ReactNode> = {
  stop: <StopIcon />,
  spinner: <Spinner className="w-4 h-4 animate-spin" />,
  run: <PlayIcon />,
  send: <SendArrowIcon />,
};

interface SubmitButtonProps {
  state: SubmitButtonState;
  /** What a click does in each mode; Run may have no handler. */
  actions: Record<SubmitAction, (() => void) | undefined>;
}

/**
 * The active execution replaces Send with Stop in every mode. When a catalog
 * crew/flow is loaded and the input is empty, the submit button RUNS it (play
 * icon) instead of sending a message.
 */
const SubmitButton: React.FC<SubmitButtonProps> = ({ state, actions }) => (
  <button
    onClick={actions[state.action]}
    disabled={state.disabled}
    title={state.title}
    aria-label={state.ariaLabel}
    className="flex-shrink-0 w-8 h-8 rounded-xl flex items-center justify-center transition-all hover:opacity-80 disabled:cursor-not-allowed"
    style={{
      backgroundColor: 'var(--bg-secondary)',
      color: state.color,
      border: '1px solid var(--border-color)',
    }}
  >
    {SUBMIT_ICONS[state.icon]}
  </button>
);

interface ImprovePromptButtonProps {
  canImprove: boolean;
  isImproving: boolean;
  improve: () => void;
}

/** Improve prompt — rewrites the typed request with prompt-engineering best practices before sending. */
const ImprovePromptButton: React.FC<ImprovePromptButtonProps> = ({ canImprove, isImproving, improve }) => (
  <button
    onClick={improve}
    disabled={!canImprove}
    className="flex-shrink-0 w-8 h-8 rounded-xl flex items-center justify-center transition-colors hover:opacity-80 disabled:opacity-40 disabled:cursor-not-allowed"
    style={{ color: 'var(--text-secondary)', backgroundColor: 'var(--bg-secondary)', border: '1px solid var(--border-color)' }}
    title="Improve this prompt with AI"
    aria-label="Improve prompt"
  >
    {isImproving ? <Spinner className="w-3.5 h-3.5 animate-spin" /> : <SparkleIcon />}
  </button>
);

interface ComposerToolbarProps {
  improve: ImprovePromptButtonProps;
  /** The "+" menu — source, memory, model, attach and the MCP tools all live there. */
  menu: React.ComponentProps<typeof ComposerMenu>;
  submit: SubmitButtonProps;
}

/** The composer's bottom row: sparkle, the "+" menu and the submit button. */
export const ComposerToolbar: React.FC<ComposerToolbarProps> = ({ improve, menu, submit }) => (
  <div className="flex items-center justify-between flex-wrap gap-2 px-4 py-2.5">
    <div className="flex items-center gap-2 ml-auto">
      <ImprovePromptButton {...improve} />
      <ComposerMenu {...menu} />
      <SubmitButton {...submit} />
    </div>
  </div>
);
