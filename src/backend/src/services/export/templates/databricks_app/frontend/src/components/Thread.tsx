// The conversation thread: messages, the live "working…" status and errors.
import type { RefObject } from 'react'
import ReactMarkdown from 'react-markdown'
import remarkGfm from 'remark-gfm'
import { linkifyCitations, mdComponents } from '@/a2ui/lib/markdown'
import { RICH, RichSurface } from '@/components/RichSurface'
import type { Msg } from '@/lib/sessions'

const Prose = ({ text }: { text: string }) => (
  <div className="prose prose-sm prose-neutral max-w-none dark:prose-invert prose-pre:bg-muted prose-pre:text-foreground prose-code:before:content-none prose-code:after:content-none">
    <ReactMarkdown remarkPlugins={[remarkGfm]} components={mdComponents}>
      {linkifyCitations(text)}
    </ReactMarkdown>
  </div>
)

function Message({ m }: { m: Msg }) {
  if (m.role === 'user') {
    // The user's own message: right-aligned grey bubble, no avatar.
    return (
      <div className="mx-auto flex max-w-3xl justify-end px-6 py-2.5">
        <div className="max-w-[80%] whitespace-pre-wrap rounded-2xl bg-muted px-4 py-2.5 text-[15px] leading-relaxed text-foreground">
          {m.text}
        </div>
      </div>
    )
  }
  // The assistant: left-aligned, full width, no avatar.
  return (
    <div className="mx-auto max-w-3xl px-6 py-2.5">
      {/* A composed surface IS the canonical rendering of the answer, so show
          ONLY it (not the raw text bubble too) — otherwise the same content
          prints twice. The backend attaches a surface only for genuine data
          answers (prose-only surfaces are dropped in _schedule_a2ui), so plain
          replies still show their text. */}
      {m.a2ui && RICH.has(m.a2ui.surfaceKind) ? (
        <RichSurface surface={m.a2ui} />
      ) : (
        <Prose text={m.text} />
      )}
    </div>
  )
}

function Working({ progress }: { progress: string | null }) {
  return (
    <div className="mx-auto max-w-3xl px-6 py-2.5">
      <div className="flex items-center gap-1.5 text-sm text-muted-foreground">
        <span className="a2-dot size-1.5 rounded-full bg-current" />
        <span className="a2-dot size-1.5 rounded-full bg-current [animation-delay:0.2s]" />
        <span className="a2-dot size-1.5 rounded-full bg-current [animation-delay:0.4s]" />
        <span className="ml-1 transition-opacity">{progress || 'working…'}</span>
      </div>
    </div>
  )
}

export interface ThreadProps {
  messages: Msg[]
  busy: boolean
  progress: string | null
  error: string | null
  threadRef: RefObject<HTMLDivElement>
  onScroll: () => void
}

export function Thread({ messages, busy, progress, error, threadRef, onScroll }: ThreadProps) {
  return (
    <div ref={threadRef} onScroll={onScroll} className="flex-1 overflow-y-auto py-7">
      {messages.map((m, i) => (
        <Message key={i} m={m} />
      ))}
      {busy && <Working progress={progress} />}
      {error && (
        <div className="mx-auto my-2 max-w-3xl rounded-lg border border-destructive/30 bg-destructive/5 px-4 py-3 text-sm text-destructive">
          {error}
        </div>
      )}
    </div>
  )
}
