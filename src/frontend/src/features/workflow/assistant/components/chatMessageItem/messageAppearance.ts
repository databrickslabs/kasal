/**
 * How a builder chat message is labelled: its intent chip, its avatar, and
 * whether it offers the catalog save action. Lookup tables, so a new intent or
 * message type is one entry rather than another branch.
 */
import SmartToyIcon from '@mui/icons-material/SmartToy';
import AssignmentIcon from '@mui/icons-material/Assignment';
import GroupIcon from '@mui/icons-material/Group';
import AccountTreeIcon from '@mui/icons-material/AccountTree';
import SettingsIcon from '@mui/icons-material/Settings';
import type { ChatMessage } from '../../types/index';

type IconComponent = typeof SmartToyIcon;
export type IntentColor = 'primary' | 'secondary' | 'success' | 'default';

const INTENT_ICONS = new Map<string, IconComponent>([
  ['generate_agent', SmartToyIcon],
  ['generate_task', AssignmentIcon],
  ['generate_crew', GroupIcon],
  ['configure_crew', SettingsIcon],
]);

const INTENT_COLORS = new Map<string, IntentColor>([
  ['generate_agent', 'primary'],
  ['generate_task', 'secondary'],
  ['generate_crew', 'success'],
]);

/** The chip icon for an intent; unknown intents get the generic plan icon. */
export const intentIcon = (intent?: string): IconComponent =>
  (intent && INTENT_ICONS.get(intent)) || AccountTreeIcon;

export const intentColor = (intent?: string): IntentColor =>
  (intent && INTENT_COLORS.get(intent)) || 'default';

/** `generate_crew` → `Generate Crew`. */
export const formatIntentLabel = (intent: string): string =>
  intent.replace(/_/g, ' ').replace(/\b\w/g, (l: string) => l.toUpperCase());

const AVATAR_COLORS: Partial<Record<ChatMessage['type'], string>> = {
  user: 'primary.main',
  execution: 'warning.main',
  trace: 'warning.main',
  result: 'success.main',
};

/** Theme palette token for the avatar of a message type. */
export const avatarColor = (type: ChatMessage['type']): string => AVATAR_COLORS[type] ?? 'secondary.main';

/** Execution and trace messages carry run output (and its log link). */
export const isRunOutput = (type: ChatMessage['type']): boolean => type === 'execution' || type === 'trace';

const CREW_GENERATED = '✓ Crew generated successfully';
const FLOW_ON_CANVAS = 'Your flow is on the canvas.';

/**
 * A finished generation offers "save to catalog". Plans generated before the
 * catalog metadata existed are recognised by their completion line.
 */
export function offersCatalogAction(message: ChatMessage): boolean {
  if (message.type !== 'assistant' || message.isIntermediate) return false;
  return Boolean(message.metadata?.catalogKind)
    || message.content.includes(CREW_GENERATED)
    || message.content.includes(FLOW_ON_CANVAS);
}

/** Whether the catalog action saves a flow (rather than a crew). */
export function catalogSavesFlow(message: ChatMessage): boolean {
  return message.metadata?.catalogKind === 'flow'
    || message.intent === 'generate_flow'
    || message.content.includes(FLOW_ON_CANVAS);
}

export function catalogSuggestedName(message: ChatMessage): string | undefined {
  const name = message.metadata?.catalogName;
  return typeof name === 'string' ? name : undefined;
}

/** Run actions (logs, approvals, …) belong to a finished run's output; they also need its job id. */
export function offersRunActions(message: ChatMessage): boolean {
  return (message.type === 'result' || message.type === 'execution') && !message.isIntermediate;
}
