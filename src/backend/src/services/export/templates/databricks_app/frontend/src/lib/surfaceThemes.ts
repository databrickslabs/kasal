// Which palette a rich A2UI surface is branded with. Mirrors Kasal chat's
// A2uiSurface, so a deployed app's surfaces match this workspace's live chat.
import type { Surface } from '@/a2ui/types'
import {
  DECK_THEMES,
  DEFAULT_DECK_THEME_ID,
  themeToDeck,
  type DeckTheme,
  type Palette,
} from '@/a2ui/lib/deckThemes'
import { WORKSPACE_THEMES } from '@/baked'

// The theme list + default id for a deliverable. When the workspace has branded
// that deliverable, its palette leads the picker (labelled "Workspace") and is the
// default; otherwise fall back to the built-in DECK_THEMES (midnight default). So
// a deployed app's decks/quizzes match this workspace's live chat out of the box,
// while users can still switch among the built-ins.
export function themesFor(deliverable: string): { themes: DeckTheme[]; defaultId: string } {
  const ws = WORKSPACE_THEMES[deliverable]
  if (!ws) return { themes: DECK_THEMES, defaultId: DEFAULT_DECK_THEME_ID }
  const wsTheme: DeckTheme = {
    ...themeToDeck(ws),
    id: `workspace-${deliverable}`,
    name: 'Teamspace',
  }
  return { themes: [wsTheme, ...DECK_THEMES], defaultId: wsTheme.id }
}

export const resolveTheme = (themes: DeckTheme[], id: string): DeckTheme =>
  themes.find((t) => t.id === id) ?? themes[0]

// A2UI surfaceKind → UIConfigurator deliverable key, for resolving the workspace
// branding palette (mirrors live chat's A2uiSurface). 'document' maps to the
// closest configurable type ('report'); unknowns fall back to 'default'.
const SURFACE_TO_DELIVERABLE: Record<string, string> = {
  dashboard: 'dashboard',
  mindmap: 'mindmap',
  quiz: 'quiz',
  flashcards: 'flashcards',
  map: 'map',
  document: 'report',
}

// Some deliverables are COMPONENTS (usable inside dashboard/document), not their
// own surfaceKind — so a surface WHOSE ROOT is one of these resolves its branding
// from the component, matching Kasal chat's A2uiSurface.
const ROOT_COMPONENT_TO_DELIVERABLE: Record<string, string> = {
  Forecast: 'forecast',
  Graph: 'graph',
  Sequence: 'sequence',
  Album: 'album',
}

// The UIConfigurator deliverable that brands a surface: its ROOT component when
// that is a component-based deliverable, else the surfaceKind mapping.
export function deliverableForSurface(surface: Surface): string {
  const rootComponent = surface.components.find((c) => c.id === surface.root)?.component
  return (
    (rootComponent && ROOT_COMPONENT_TO_DELIVERABLE[rootComponent]) ||
    SURFACE_TO_DELIVERABLE[surface.surfaceKind] ||
    'default'
  )
}

// Built-in default palette (UIConfigurator "Default") so a surface always has a
// full --a2-* token set even when this workspace shipped no branding — surfaces
// are never unstyled.
const DEFAULT_PALETTE: Palette = {
  accent: '#2272B4',
  background: '#FFFFFF',
  surface: '#F8FAFC',
  text: '#0F172A',
  heading: '#0F172A',
  muted: '#64748B',
}

// The workspace palette for a surface kind, with sensible fallbacks. Fed to
// themeToTokens so cards/tables/dashboards/decks inherit the workspace colors —
// the SAME --a2-* token mechanism the inline chat surface uses.
function paletteForDeliverable(deliverable: string): Palette {
  return WORKSPACE_THEMES[deliverable] ?? WORKSPACE_THEMES.default ?? DEFAULT_PALETTE
}
function paletteForKind(kind: string): Palette {
  return paletteForDeliverable(SURFACE_TO_DELIVERABLE[kind] ?? 'default')
}

// The ACTIVE deck theme → the frame's --a2-* palette, so a themed deck surface's
// outer chrome (toolbar, padding, border) matches the slide inside. A deck with a
// live theme picker (presentation/quiz) switches its DeckThemeContext but the frame
// used to stay on the static workspace palette — a black frame around a Slate deck.
// Deriving the frame from the picked theme keeps them one cohesive surface.
function deckToPalette(t: DeckTheme): Palette {
  return {
    accent: t.accent,
    background: t.bg,
    surface: t.bg,
    text: t.fg,
    heading: t.title,
    muted: t.muted,
  }
}

// The palette a surface's frame is drawn with: the picked deck theme when the
// surface has one, else its deliverable's workspace palette, else its kind's.
export function framePalette(kind: string, deliverable?: string, frameTheme?: DeckTheme): Palette {
  return frameTheme
    ? deckToPalette(frameTheme)
    : deliverable
      ? paletteForDeliverable(deliverable)
      : paletteForKind(kind)
}
