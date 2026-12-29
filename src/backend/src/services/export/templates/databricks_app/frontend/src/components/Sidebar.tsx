// The session sidebar: new chat, the "Recent" list with per-session menus, and
// the signed-in user with the light/dark toggle.
import { useEffect, useRef, useState, type RefObject } from 'react'
import { Moon, MoreVertical, PanelLeftClose, Pencil, Plus, Sun, Trash2 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { DISPLAY_NAME } from '@/baked'
import type { Session } from '@/lib/sessions'
import { cn } from '@/lib/utils'

const ICON_BUTTON = 'size-8 shrink-0 text-muted-foreground hover:text-foreground'

interface Rename {
  renamingId: string | null
  value: string
  setValue: (value: string) => void
  inputRef: RefObject<HTMLInputElement>
  start: (s: Session) => void
  commit: () => void
  cancel: () => void
}

// Inline rename of one session at a time; the input stays focused even after
// the dropdown that started it closes.
function useRename(onRename: (id: string, title: string) => void): Rename {
  const [renamingId, setRenamingId] = useState<string | null>(null)
  const [value, setValue] = useState('')
  const inputRef = useRef<HTMLInputElement>(null)
  useEffect(() => {
    if (renamingId) {
      inputRef.current?.focus()
      inputRef.current?.select()
    }
  }, [renamingId])
  const start = (s: Session) => {
    setValue(s.title || '')
    setRenamingId(s.id)
  }
  const commit = () => {
    if (renamingId) onRename(renamingId, value.trim())
    setRenamingId(null)
  }
  return { renamingId, value, setValue, inputRef, start, commit, cancel: () => setRenamingId(null) }
}

function SessionMenu({ onRename, onDelete }: { onRename: () => void; onDelete: () => void }) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          onClick={(e) => e.stopPropagation()}
          aria-label="Chat options"
          className="shrink-0 rounded p-0.5 text-muted-foreground/60 opacity-0 transition-colors hover:bg-background hover:text-foreground focus:opacity-100 group-hover:opacity-100 data-[state=open]:opacity-100 data-[state=open]:text-foreground"
        >
          <MoreVertical className="size-4" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" onCloseAutoFocus={(e) => e.preventDefault()}>
        <DropdownMenuItem onSelect={onRename}>
          <Pencil /> Rename
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <DropdownMenuItem className="text-destructive focus:text-destructive" onSelect={onDelete}>
          <Trash2 /> Delete
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

function RenameInput({ rename }: { rename: Rename }) {
  return (
    <input
      ref={rename.inputRef}
      value={rename.value}
      onChange={(e) => rename.setValue(e.target.value)}
      onClick={(e) => e.stopPropagation()}
      onBlur={rename.commit}
      onKeyDown={(e) => {
        if (e.key === 'Enter') rename.commit()
        if (e.key === 'Escape') rename.cancel()
      }}
      className="min-w-0 flex-1 rounded border border-input bg-background px-1.5 py-0.5 text-sm text-foreground outline-none ring-1 ring-ring"
    />
  )
}

interface SessionRowProps {
  session: Session
  active: boolean
  running: boolean
  rename: Rename
  onSelect: (id: string) => void
  onRemove: (id: string) => void
}

function SessionRow({ session: s, active, running, rename, onSelect, onRemove }: SessionRowProps) {
  const renaming = rename.renamingId === s.id
  return (
    <div
      onClick={() => !renaming && onSelect(s.id)}
      title={s.title}
      className={cn(
        'group flex items-center gap-1.5 rounded-lg px-2.5 py-2 text-sm text-muted-foreground transition-colors hover:bg-accent hover:text-foreground',
        !renaming && 'cursor-pointer',
        active && 'bg-accent font-medium text-foreground',
      )}
    >
      {renaming ? (
        <RenameInput rename={rename} />
      ) : (
        <>
          {/* Session "icon" — a tiny spinner while this session has a turn in
              flight, matching Kasal's per-session SessionSpinner. */}
          {running && (
            <span
              className="size-2 shrink-0 animate-spin rounded-full border border-current border-t-transparent text-primary"
              aria-label="Running"
            />
          )}
          <span className="flex-1 truncate text-[13px]">{s.title || 'New chat'}</span>
          <SessionMenu onRename={() => rename.start(s)} onDelete={() => onRemove(s.id)} />
        </>
      )}
    </div>
  )
}

function UserFooter({ userName, dark, onToggleDark }: { userName: string; dark: boolean; onToggleDark: () => void }) {
  return (
    <div className="mt-1 flex items-center justify-between gap-2 border-t pt-3">
      <div className="flex min-w-0 items-center gap-2">
        <span className="grid size-7 shrink-0 place-items-center rounded-full bg-muted text-xs font-semibold text-foreground">
          {(userName || 'Y').slice(0, 1).toUpperCase()}
        </span>
        <span className="truncate text-sm text-foreground">{userName || 'You'}</span>
      </div>
      <Button
        variant="ghost"
        size="icon"
        className={ICON_BUTTON}
        onClick={onToggleDark}
        aria-label={dark ? 'Switch to light mode' : 'Switch to dark mode'}
        title={dark ? 'Light mode' : 'Dark mode'}
      >
        {dark ? <Sun className="size-4" /> : <Moon className="size-4" />}
      </Button>
    </div>
  )
}

export interface SidebarProps {
  sessions: Session[]
  activeId: string
  // Sessions with a turn in flight.
  pending: Set<string>
  onSelect: (id: string) => void
  onNewChat: () => void
  onRemove: (id: string) => void
  onRename: (id: string, title: string) => void
  onCollapse: () => void
  userName: string
  dark: boolean
  onToggleDark: () => void
}

export function Sidebar(props: SidebarProps) {
  const { sessions, activeId, pending, onSelect, onRemove } = props
  const rename = useRename(props.onRename)
  return (
    <aside className="flex min-h-0 flex-col gap-3 border-r bg-secondary/40 p-4">
      <div className="flex items-center justify-between gap-2">
        <div className="px-1 py-1 text-[17px] font-bold tracking-tight">{DISPLAY_NAME}</div>
        <Button
          variant="ghost"
          size="icon"
          className={ICON_BUTTON}
          onClick={props.onCollapse}
          aria-label="Collapse sidebar"
          title="Collapse sidebar"
        >
          <PanelLeftClose className="size-4" />
        </Button>
      </div>
      <Button onClick={props.onNewChat} variant="secondary" className="w-full justify-center">
        <Plus className="size-4" /> New chat
      </Button>
      {sessions.length > 0 && (
        <div className="px-1 pt-1 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
          Recent
        </div>
      )}
      <nav className="-mr-1 flex flex-1 flex-col gap-0.5 overflow-y-auto pr-1">
        {sessions.map((s) => (
          <SessionRow
            key={s.id}
            session={s}
            active={s.id === activeId}
            running={pending.has(s.id)}
            rename={rename}
            onSelect={onSelect}
            onRemove={onRemove}
          />
        ))}
      </nav>
      <UserFooter userName={props.userName} dark={props.dark} onToggleDark={props.onToggleDark} />
    </aside>
  )
}
