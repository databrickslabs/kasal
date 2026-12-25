import type { LucideIcon } from 'lucide-react';
import { Brain, ChartBar, CircleHelp, Layers, LayoutDashboard, Map, Presentation, Sparkles, Workflow } from 'lucide-react';

export const STARTERS: Starter[] = [
  { label: 'Create a skill', prefill: 'Create a skill for ', icon: Sparkles },
  { label: 'Create a presentation', prefill: 'Create a presentation about ', icon: Presentation },
  { label: 'Create a diagram', prefill: 'Create a diagram of ', icon: Workflow },
  { label: 'Create a quiz', prefill: 'Create a quiz about ', icon: CircleHelp },
  { label: 'Create a dashboard', prefill: 'Create a dashboard of ', icon: LayoutDashboard },
  { label: 'Show a map', prefill: 'Show the map of ', icon: Map },
  { label: 'Create a mindmap', prefill: 'Create a mindmap of ', icon: Brain },
  { label: 'Create flashcards', prefill: 'Create flashcards about ', icon: Layers },
  { label: 'Create a chart', prefill: 'Create a chart of ', icon: ChartBar },
];

/**
 * Starter chips for a NEW chat: nine things Kasal builds from a sentence.
 * Each chip drops an opening phrase into the composer (via the landing's
 * prefill) so the user finishes the sentence — it never sends on its own.
 * Shown only on the landing (ChatEmptyState), never mid-conversation, and
 * deliberately not in the "+" picker, which is for settings and attachments.
 */
export interface Starter {
  label: string;
  /** Opening text placed in the composer, with a trailing space to continue. */
  prefill: string;
  icon: LucideIcon;
}
