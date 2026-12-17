import { useEffect, useRef, useState } from 'react'
import { Check, ChevronDown, Clock3, LoaderCircle, MessageSquare, Search, X } from 'lucide-react'
import type { ChatActivity, ChatThread } from '../lib/api'

export function elapsed(since: string, now: number) {
  const seconds = Math.max(0, Math.floor((now - Date.parse(since)) / 1000))
  if (!Number.isFinite(seconds)) return 'just now'
  if (seconds < 60) return `${seconds}s`
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ${Math.floor(seconds % 3600 / 60)}m`
  return `${Math.floor(seconds / 86400)}d`
}
export function activityLabel(activity?: ChatActivity) {
  if (activity?.status === 'running') return 'Running'
  if (activity?.status === 'failed') return 'Failed'
  if (activity?.status === 'waiting') return activity.needs_approval ? 'Needs approval' : 'Waiting for you'
  return 'Last active'
}

export function ChatHistory({ threads, selected, disabled, onSelect }: { threads: ChatThread[]; selected: string; disabled?: boolean; onSelect: (id: string) => void }) {
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const [filter, setFilter] = useState('all')
  const [now, setNow] = useState(Date.now)
  const root = useRef<HTMLDivElement>(null)
  const trigger = useRef<HTMLButtonElement>(null)
  const running = threads.filter(thread => thread.activity?.status === 'running').length
  useEffect(() => { const timer = window.setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(timer) }, [])
  useEffect(() => {
    if (!open) return
    function dismiss(event: PointerEvent) { if (!root.current?.contains(event.target as Node)) setOpen(false) }
    document.addEventListener('pointerdown', dismiss)
    return () => document.removeEventListener('pointerdown', dismiss)
  }, [open])
  const shown = threads.filter(thread => thread.title.toLowerCase().includes(search.toLowerCase()) && (filter === 'all' || thread.activity?.status === filter))
    .sort((a, b) => Number(b.activity?.status === 'running') - Number(a.activity?.status === 'running') || Date.parse(b.activity?.since ?? b.updated_at) - Date.parse(a.activity?.since ?? a.updated_at))
  function close() { setOpen(false); trigger.current?.focus() }
  return <div className="chat-history" ref={root} onKeyDown={event => { if (event.key === 'Escape') { event.stopPropagation(); close() } }}>
    <button ref={trigger} type="button" className="chat-history-trigger" aria-label="Chat history" aria-expanded={open} aria-controls="chat-history-panel" disabled={disabled} onClick={() => { if (!open) { setSearch(''); setFilter('all') } setOpen(value => !value) }}>
      <MessageSquare size={14} /><span>{threads.find(thread => thread.id === selected)?.title ?? 'New chat'}</span>{running > 0 ? <small aria-label={`${running} chats running`}><LoaderCircle size={11} className="spin" />{running}</small> : null}<ChevronDown size={14} />
    </button>
    {open ? <section id="chat-history-panel" className="chat-history-panel" aria-label="Chat history list">
      <header><strong>Chat history</strong><button type="button" aria-label="Close chat history" onClick={close}><X size={15} /></button></header>
      <label className="chat-history-search"><Search size={14} /><input autoFocus aria-label="Search chat titles" placeholder="Search chat titles…" value={search} onChange={event => setSearch(event.target.value)} /></label>
      <div className="chat-history-filters" aria-label="Filter chats">{([['all', 'All'], ['running', 'Running'], ['waiting', 'Waiting']] as const).map(([value, label]) => <button type="button" key={value} aria-pressed={filter === value} onClick={() => setFilter(value)}>{label}{value === 'running' && running > 0 ? ` ${running}` : ''}</button>)}</div>
      <div className="chat-history-list">{shown.map(thread => <button type="button" className="chat-history-row" data-status={thread.activity?.status ?? 'idle'} aria-current={thread.id === selected ? 'true' : undefined} key={thread.id} onClick={() => { onSelect(thread.id); close() }}>
        <span className="chat-history-state">{thread.activity?.status === 'running' ? <LoaderCircle size={14} className="spin" /> : thread.activity?.status === 'waiting' ? <Clock3 size={14} /> : <MessageSquare size={14} />}</span>
        <span className="chat-history-description"><strong>{thread.title}</strong><span>{thread.access_role !== 'owner' && thread.activity?.status === 'waiting' ? 'Waiting for owner' : activityLabel(thread.activity)}<span aria-hidden="true"> · </span><time title={new Date(thread.activity?.since ?? thread.updated_at).toLocaleString()}>{elapsed(thread.activity?.since ?? thread.updated_at, now)}{thread.activity?.status === 'idle' || !thread.activity ? ' ago' : ''}</time>{thread.access_role !== 'owner' ? ' · Shared' : ''}</span></span>
        {thread.id === selected ? <Check size={13} /> : null}
      </button>)}{!shown.length ? <p className="chat-history-empty">{threads.length ? 'No matching chats.' : 'Your chats will appear here.'}</p> : null}</div>
      <footer>{threads.length} chats · Running chats stay active when you switch.</footer>
    </section> : null}
  </div>
}
