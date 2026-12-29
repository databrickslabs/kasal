// A composed A2UI surface, rendered in the frame every rich surface shares.
import { useRef, type CSSProperties, type ReactNode, type RefObject } from 'react'
import { Check, Download, Maximize2, Palette } from 'lucide-react'
import type { Surface } from '@/a2ui/types'
import { A2UIRenderer } from '@/a2ui/A2UIRenderer'
import { downloadElementPng } from '@/a2ui/lib/download'
import { DECK_THEME_KEY, DeckThemeContext, themeToTokens, type DeckTheme } from '@/a2ui/lib/deckThemes'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { useDeckThemeChoice } from '@/hooks/useDeckThemeChoice'
import { deliverableForSurface, framePalette, resolveTheme, themesFor } from '@/lib/surfaceThemes'

// Surface kinds that render as a rich A2UI surface in addition to the text bubble.
// Keep in sync with the shared renderer's surface kinds (src/shared/a2ui — live
// chat's A2uiSurface). A kind the composer can emit but that's missing here is
// silently dropped at render time, so new kinds (flashcards, map, …) must be added.
export const RICH = new Set([
  'document',
  'dashboard',
  'mindmap',
  'quiz',
  'flashcards',
  'map',
])

// The quiz keeps its own theme choice (independent of the deck's), using the same
// palette set as presentations.
const QUIZ_THEME_KEY = 'kasal.quizTheme'

const TOOLBAR_BUTTON = 'h-7 gap-1 px-2 text-xs'

// A native "Full screen" control for the surface frame.
function FullscreenButton({ frameRef }: { frameRef: RefObject<HTMLDivElement | null> }) {
  const toggleFullscreen = () => {
    const el = frameRef.current
    if (!el) return
    if (document.fullscreenElement === el) void document.exitFullscreen?.()
    else void el.requestFullscreen?.().catch(() => {})
  }
  return (
    <Button
      variant="ghost"
      size="sm"
      className={TOOLBAR_BUTTON}
      onClick={toggleFullscreen}
      aria-label="Full screen"
      title="Full screen"
    >
      <Maximize2 className="size-3.5" />
    </Button>
  )
}

interface SurfaceShellProps {
  kind: string
  // The UIConfigurator deliverable to brand from (resolved via the root component
  // for Forecast/Graph/Sequence/Album). Falls back to the surfaceKind palette.
  deliverable?: string
  controls?: (contentRef: RefObject<HTMLDivElement | null>) => ReactNode
  children: ReactNode
  // A deck surface (presentation/quiz) with a live theme picker passes its ACTIVE
  // deck theme so the frame matches the slide inside when the user switches themes.
  // Omitted for token surfaces (dashboard/document), which keep the workspace palette.
  frameTheme?: DeckTheme
}

// The shared frame every rich surface renders in. It injects the workspace
// branding palette as the `--a2-*` tokens the shadcn primitives consume (the
// SAME mechanism Kasal chat's A2uiSurface uses, so cards/tables/dashboards/decks
// match this workspace's colors) and adds a native "Full screen" control. The
// `.kasal-a2ui` class wires the fullscreen page background/padding (index.css).
// `controls` receives the content ref so per-surface buttons (e.g. PNG) can
// snapshot just the content, not the toolbar.
function SurfaceShell({ kind, deliverable, controls, children, frameTheme }: SurfaceShellProps) {
  const frameRef = useRef<HTMLDivElement>(null)
  const contentRef = useRef<HTMLDivElement>(null)
  const tokenStyle = themeToTokens(framePalette(kind, deliverable, frameTheme)) as CSSProperties
  return (
    <div ref={frameRef} data-surface-kind={kind} className="kasal-a2ui mt-3" style={tokenStyle}>
      <Card className="overflow-hidden">
        <div className="flex items-center justify-end gap-1 border-b bg-muted/40 px-3 py-1.5">
          {controls?.(contentRef)}
          <FullscreenButton frameRef={frameRef} />
        </div>
        <div ref={contentRef} className="bg-card p-5">
          {children}
        </div>
      </Card>
    </div>
  )
}

interface ThemePickerProps {
  themes: DeckTheme[]
  themeId: string
  setThemeId: (id: string) => void
  activeName: string
}

// The deck/quiz theme picker (one palette set, shared by presentations + quizzes).
function ThemePicker({ themes, themeId, setThemeId, activeName }: ThemePickerProps) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="ghost" size="sm" className={TOOLBAR_BUTTON}>
          <Palette className="size-3.5" /> Theme: {activeName}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        {themes.map((t) => (
          <DropdownMenuItem key={t.id} onSelect={() => setThemeId(t.id)} className="gap-2">
            <span className="size-3 rounded-full" style={{ background: t.accent }} />
            {t.name}
            {t.id === themeId && <Check className="ml-auto size-3.5" />}
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

// A presentation surface: ONE theme across all slides (workspace palette when the
// workspace branded presentations, else Midnight), switchable via the Theme picker;
// the choice persists and drives the deck's PowerPoint export (the download button
// lives inside the shared SlideDeck, so it behaves identically here and in Kasal
// chat — one implementation).
function PresentationSurface({ surface }: { surface: Surface }) {
  const { themes, defaultId } = themesFor('presentation')
  const [themeId, setThemeId] = useDeckThemeChoice(DECK_THEME_KEY, themes, defaultId)
  const theme = resolveTheme(themes, themeId)
  return (
    <SurfaceShell
      kind="presentation"
      frameTheme={theme}
      controls={() => (
        <ThemePicker themes={themes} themeId={themeId} setThemeId={setThemeId} activeName={theme.name} />
      )}
    >
      <DeckThemeContext.Provider value={theme}>
        <A2UIRenderer payload={surface} />
      </DeckThemeContext.Provider>
    </SurfaceShell>
  )
}

// A quiz surface: a theme picker (same palette as decks) wrapping the interactive
// quiz; the choice persists. Mirrors PresentationSurface, minus the PPTX export.
function QuizSurface({ surface }: { surface: Surface }) {
  const { themes, defaultId } = themesFor('quiz')
  const [themeId, setThemeId] = useDeckThemeChoice(QUIZ_THEME_KEY, themes, defaultId)
  const theme = resolveTheme(themes, themeId)
  return (
    <SurfaceShell
      kind="quiz"
      frameTheme={theme}
      controls={() => (
        <ThemePicker themes={themes} themeId={themeId} setThemeId={setThemeId} activeName={theme.name} />
      )}
    >
      <DeckThemeContext.Provider value={theme}>
        <A2UIRenderer payload={surface} />
      </DeckThemeContext.Provider>
    </SurfaceShell>
  )
}

// Visual surfaces get a PNG snapshot of their content.
const PNG_KINDS = new Set(['dashboard', 'mindmap', 'map'])

function PngButton({ kind, contentRef }: { kind: string; contentRef: RefObject<HTMLDivElement | null> }) {
  return (
    <Button
      variant="ghost"
      size="sm"
      className={TOOLBAR_BUTTON}
      onClick={() => contentRef.current && downloadElementPng(contentRef.current, `${kind}.png`)}
    >
      <Download className="size-3.5" /> PNG
    </Button>
  )
}

// A rich A2UI surface. Presentations/quizzes get a themed deck picker; visual
// surfaces (dashboard, mindmap, map) get a PNG snapshot. All render in the shared
// SurfaceShell, so every kind inherits the workspace palette + full-screen control
// and looks the same as Kasal chat. (Tables carry their own CSV button.)
export function RichSurface({ surface }: { surface: Surface }) {
  const kind = surface.surfaceKind
  if (kind === 'presentation') return <PresentationSurface surface={surface} />
  if (kind === 'quiz') return <QuizSurface surface={surface} />
  // Brand from the root-component deliverable (Forecast/Graph/Sequence/Album) when
  // applicable, else the surfaceKind — so a document rooted on one of those uses
  // its own configured palette.
  const deliverable = deliverableForSurface(surface)
  // Provide the palette via DeckThemeContext so theme-aware visual surfaces (the
  // mindmap canvas + nodes, the map legend, the Forecast/Graph/Sequence series
  // colors) follow the workspace colors — parity with Kasal chat. (Dashboards read
  // --a2-* tokens from SurfaceShell, so the context is a harmless no-op there.)
  const { themes, defaultId } = themesFor(deliverable)
  const theme = resolveTheme(themes, defaultId)
  return (
    <SurfaceShell
      kind={kind}
      deliverable={deliverable}
      controls={PNG_KINDS.has(kind) ? (contentRef) => <PngButton kind={kind} contentRef={contentRef} /> : undefined}
    >
      <DeckThemeContext.Provider value={theme}>
        <A2UIRenderer payload={surface} />
      </DeckThemeContext.Provider>
    </SurfaceShell>
  )
}
