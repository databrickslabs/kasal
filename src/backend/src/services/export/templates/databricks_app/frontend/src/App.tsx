import { useState, type ReactNode } from 'react'
import { PanelLeft } from 'lucide-react'
import { STARTER_PROMPTS } from '@/baked'
import { Composer, StarterPrompts } from '@/components/Composer'
import { Sidebar } from '@/components/Sidebar'
import { Thread } from '@/components/Thread'
import { Button } from '@/components/ui/button'
import { useChat } from '@/hooks/useChat'
import { useFollowThread } from '@/hooks/useFollowThread'
import { useTurnProgress, useUserName } from '@/hooks/useServerStatus'
import { useUiPrefs } from '@/hooks/useUiPrefs'
import { cn } from '@/lib/utils'

function OpenSidebarButton({ onClick }: { onClick: () => void }) {
  return (
    <Button
      variant="outline"
      size="icon"
      className="absolute left-3 top-3 z-10 size-8 bg-background text-muted-foreground hover:text-foreground"
      onClick={onClick}
      aria-label="Open sidebar"
      title="Open sidebar"
    >
      <PanelLeft className="size-4" />
    </Button>
  )
}

// New chat: composer centered on screen, example prompts underneath.
function EmptyState({ composer, onPick }: { composer: ReactNode; onPick: (text: string) => void }) {
  return (
    <div className="flex flex-1 flex-col items-center justify-center overflow-y-auto px-6 py-7">
      <div className="w-full">
        <h1 className="mb-6 text-center text-3xl font-semibold tracking-tight">How can I help you today?</h1>
        {composer}
        <StarterPrompts prompts={STARTER_PROMPTS} onPick={onPick} />
      </div>
    </div>
  )
}

export default function App() {
  const prefs = useUiPrefs()
  const chat = useChat(prefs.mode)
  const userName = useUserName()
  const [input, setInput] = useState('')
  const active = chat.sessions.find((s) => s.id === chat.activeId) ?? chat.sessions[0]
  // True only when the *currently viewed* session has a turn in flight.
  const busy = chat.pending.has(chat.activeId)
  const progress = useTurnProgress(busy, chat.activeId)
  const thread = useFollowThread(active?.messages, busy)
  const send = (text: string) => {
    if (!chat.submit(text)) return
    setInput('')
    thread.follow() // the user just sent — follow the new messages
  }
  const composer = (
    <Composer input={input} setInput={setInput} onSubmit={send} mode={prefs.mode} setMode={prefs.setMode} busy={busy} onStop={chat.stop} />
  )
  return (
    <div className={cn('grid h-screen', prefs.sidebarOpen ? 'grid-cols-[264px_1fr]' : 'grid-cols-1')}>
      {prefs.sidebarOpen && (
        <Sidebar
          sessions={chat.sessions}
          activeId={chat.activeId}
          pending={chat.pending}
          onSelect={chat.setActiveId}
          onNewChat={() => {
            chat.newChat()
            setInput('')
          }}
          onRemove={chat.removeSession}
          onRename={chat.renameSession}
          onCollapse={() => prefs.setSidebarOpen(false)}
          userName={userName}
          dark={prefs.dark}
          onToggleDark={() => prefs.setDark((d) => !d)}
        />
      )}
      <main className="relative flex min-h-0 min-w-0 flex-col bg-background">
        {!prefs.sidebarOpen && <OpenSidebarButton onClick={() => prefs.setSidebarOpen(true)} />}
        {active.messages.length === 0 ? (
          <EmptyState composer={composer} onPick={send} />
        ) : (
          <>
            <Thread messages={active.messages} busy={busy} progress={progress} error={chat.error} threadRef={thread.threadRef} onScroll={thread.onScroll} />
            {/* Composer — pinned; only the thread above scrolls. */}
            <div className="shrink-0 bg-background px-6 py-4">{composer}</div>
          </>
        )}
      </main>
    </div>
  )
}
