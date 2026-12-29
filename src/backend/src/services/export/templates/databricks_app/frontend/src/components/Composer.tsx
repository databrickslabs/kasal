// The chat composer: the prompt box, the answer-mode pill and send/stop.
import { ArrowUp, Check, ChevronDown, Sparkles, Square } from 'lucide-react'
import { Button } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { cn } from '@/lib/utils'

// Answer depth: Chat = a single fast agent (no crew); Research = the full crew
// with fast tools; Deep Research = the full crew with deep tools + reasoning.
const MODES: { id: string; label: string; hint: string }[] = [
  { id: 'chat', label: 'Chat', hint: 'Quick answer from a single agent' },
  { id: 'research', label: 'Research', hint: 'Full crew with reasoning' },
  { id: 'deep', label: 'Deep Research', hint: 'Deep tools with planning & reasoning' },
]

interface ModeMenuProps {
  mode: string
  setMode: (mode: string) => void
}

function ModeMenu({ mode, setMode }: ModeMenuProps) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="h-8 shrink-0 gap-1 rounded-lg border bg-transparent px-2.5 text-xs font-medium text-muted-foreground hover:bg-accent hover:text-foreground"
          aria-label="Answer mode"
        >
          {MODES.find((m) => m.id === mode)?.label ?? 'Research'}
          <ChevronDown className="size-3.5 opacity-70" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" side="top" className="w-64">
        <DropdownMenuLabel className="px-2.5 py-1.5 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">
          Answer mode
        </DropdownMenuLabel>
        {MODES.map((m) => (
          <DropdownMenuItem key={m.id} onSelect={() => setMode(m.id)} className="items-start gap-2">
            <Check
              className={cn('mt-0.5 size-4 shrink-0', mode === m.id ? 'opacity-100' : 'opacity-0')}
            />
            <div className="flex flex-col">
              <span className="font-medium">{m.label}</span>
              <span className="text-xs text-muted-foreground">{m.hint}</span>
            </div>
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

// The send button mirrors Kasal's up-arrow, and becomes a Stop (square) button
// while a turn is generating.
function SendOrStop({ busy, canSend, onStop }: { busy: boolean; canSend: boolean; onStop: () => void }) {
  if (busy) {
    return (
      <Button
        type="button"
        variant="secondary"
        size="icon"
        className="size-8 shrink-0 rounded-xl"
        onClick={onStop}
        aria-label="Stop generating"
        title="Stop"
      >
        <Square className="size-4 fill-current" />
      </Button>
    )
  }
  return (
    <Button
      type="submit"
      variant="secondary"
      size="icon"
      disabled={!canSend}
      className="size-8 shrink-0 rounded-xl"
      aria-label="Send message"
      title="Send"
    >
      <ArrowUp className="size-4" />
    </Button>
  )
}

export interface ComposerProps extends ModeMenuProps {
  input: string
  setInput: (text: string) => void
  onSubmit: (text: string) => void
  busy: boolean
  onStop: () => void
}

// Shared between the centered empty state and the pinned bottom bar, so it stays
// identical in both places. Enter submits; Shift+Enter adds a line.
export function Composer({ input, setInput, onSubmit, mode, setMode, busy, onStop }: ComposerProps) {
  return (
    <form
      onSubmit={(e) => {
        e.preventDefault()
        onSubmit(input)
      }}
      className="mx-auto w-full max-w-3xl rounded-3xl border border-input bg-background shadow-sm transition-colors focus-within:border-muted-foreground/40"
    >
      {/* Top row — sparkle icon + textarea, matching Kasal's chat-mode input. */}
      <div className="flex items-start gap-3 px-5 pt-4 pb-1">
        <Sparkles className="mt-1 size-5 shrink-0 text-muted-foreground" strokeWidth={1.5} />
        <textarea
          className="max-h-40 min-h-[28px] flex-1 resize-none bg-transparent py-1 text-[15px] leading-relaxed outline-none placeholder:text-muted-foreground"
          value={input}
          placeholder="Ask a question…"
          rows={2}
          onChange={(e) => setInput(e.target.value)}
          onInput={(e) => {
            const el = e.currentTarget
            el.style.height = 'auto'
            el.style.height = Math.min(el.scrollHeight, 160) + 'px'
          }}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
              e.preventDefault()
              onSubmit(input)
            }
          }}
        />
      </div>
      {/* Bottom row — answer-mode pill + send, right-aligned like Kasal. */}
      <div className="flex items-center justify-end gap-2 px-4 pb-2.5 pt-1">
        <ModeMenu mode={mode} setMode={setMode} />
        <SendOrStop busy={busy} canSend={!!input.trim()} onStop={onStop} />
      </div>
    </form>
  )
}

// Crew-relevant example prompts, shown under the composer on the empty screen.
export function StarterPrompts({ prompts, onPick }: { prompts: string[]; onPick: (text: string) => void }) {
  if (prompts.length === 0) return null
  return (
    <div className="mx-auto mt-4 flex max-w-3xl flex-wrap justify-center gap-2.5">
      {prompts.map((s) => (
        <Button
          key={s}
          variant="outline"
          className="h-auto rounded-full px-4 py-2 text-left font-normal"
          onClick={() => onPick(s)}
        >
          {s}
        </Button>
      ))}
    </div>
  )
}
