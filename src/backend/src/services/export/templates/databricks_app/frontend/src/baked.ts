// Values Kasal bakes into this app at export time. The exporter renders
// baked.json from baked.json.template, substituting its {{…}} tokens with JSON
// literals, so this module (and everything importing it) stays plain TypeScript.
import type { Palette } from '@/a2ui/lib/deckThemes'
import baked from './baked.json'

// The crew's display name, shown as the sidebar title.
export const DISPLAY_NAME: string = baked.displayName

// Crew-relevant starter prompts, generated at export time from this crew's tasks
// (empty array => no suggestion row is shown). See export/app_tokens.py starter_prompts.
export const STARTER_PROMPTS: string[] = baked.starterPrompts

// Workspace deck/quiz theme palettes from the UIConfigurator (deliverable ->
// palette), baked at export time. {} when the workspace is unconfigured or
// Predefined UI is disabled → built-in themes only (today's behavior). The cast
// is robust to the stored Theme type carrying keys beyond the renderer Palette.
export const WORKSPACE_THEMES = baked.workspaceThemes as Record<string, Palette>
