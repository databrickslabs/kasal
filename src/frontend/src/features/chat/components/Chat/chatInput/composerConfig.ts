/**
 * The chat composer's fixed vocabulary — slash commands, placeholders, the
 * knowledge tool it equips — and the textarea sizing it applies.
 */

// The crew tool that searches uploaded knowledge. Passed to the dispatcher so a
// generated crew can read files attached in chat.
export const KNOWLEDGE_TOOL = 'DatabricksKnowledgeSearchTool';

export interface SlashCommand {
  /** What gets inserted; a trailing space means "then type an argument". */
  command: string;
  /** Names the argument the command expects. */
  arg?: string;
  description: string;
}

// The palette shown while typing "/". Deliberately short: everything else the
// chat can do has a button or a plain-language path now, and a long palette
// buried the three that matter.
export const SLASH_COMMANDS: SlashCommand[] = [
  { command: '/skill ', arg: 'topic', description: 'Draft a skill — bare /skill captures this conversation' },
  { command: '/refine ', arg: 'instruction', description: 'Refine the current result' },
  { command: '/clear', description: 'Clear chat history' },
];

// NOTE: there is deliberately NO per-message output-format picker. The
// deliverable type (presentation, dashboard, quiz, …) is derived from the
// request's content by crew generation + deliverable inference (backend
// ui_emission.py); an enumerated format list would not scale as output
// varieties grow.

// The stable placeholder shown while typing/focused and in the conversation composer.
export const BASE_PLACEHOLDER = 'Ask a question...';

// Landing-only rotating hints that advertise what Kasal can build WITHOUT adding a
// format picker (the deliverable is inferred from the request text by the backend).
// Dashboard leads; each hint uses the keyword the inference matches on, so adopting
// the phrasing yields the intended deliverable.
export const LANDING_HINTS = [
  'Create a dashboard of last quarter’s sales…',
  'Make a presentation on the product roadmap…',
  'Write a quiz to test the team on onboarding…',
  'Turn these notes into flashcards…',
  'Build a photo album from the launch event…',
  'Map out a mindmap of the strategy…',
];
export const HINT_INTERVAL_MS = 3200;

/** The textarea grows with its content up to this height (px), then scrolls. */
export const MAX_TEXTAREA_HEIGHT = 160;

/** The commands whose name starts with what is typed. */
export function filterSlashCommands(value: string): SlashCommand[] {
  return SLASH_COMMANDS.filter((cmd) => cmd.command.toLowerCase().startsWith(value.toLowerCase()));
}

export const prefersReducedMotion = (): boolean =>
  typeof window !== 'undefined' &&
  typeof window.matchMedia === 'function' &&
  window.matchMedia('(prefers-reduced-motion: reduce)').matches;

/** Auto-grow the textarea to its content, capped at MAX_TEXTAREA_HEIGHT. */
export function growTextarea(el: HTMLTextAreaElement): void {
  el.style.height = 'auto';
  el.style.height = Math.min(el.scrollHeight, MAX_TEXTAREA_HEIGHT) + 'px';
}

/**
 * Focus the textarea after its value was set programmatically, then grow it and
 * put the caret at the end. The textarea is controlled, so scrollHeight is only
 * correct once React has committed the new value — hence the animation frame.
 */
export function growAndPlaceCaret(el: HTMLTextAreaElement): void {
  el.focus();
  requestAnimationFrame(() => {
    growTextarea(el);
    el.setSelectionRange(el.value.length, el.value.length);
  });
}
