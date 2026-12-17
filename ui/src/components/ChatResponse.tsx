import { useEffect, useState, type ReactNode } from 'react'
import { Check, CheckCheck, ChevronDown, ChevronRight, CircleStop, Copy, CornerDownLeft, GitBranch, LoaderCircle, TriangleAlert } from 'lucide-react'
import type { ChatStep } from '../lib/api'
import { IconButton } from './Button'
import './chat-response.css'

// A deliberately small, safe prose renderer. React escapes all text; HTML and
// remote images are never evaluated. Data tables belong in bound widgets.
function inline(text: string): ReactNode[] {
  return text.split(/(`[^`\n]+`|\*\*[^*\n]+\*\*|\[[^\]\n]+\]\(https?:\/\/[^\s)]+\))/g).map((part, i) => {
    if (part.startsWith('`') && part.endsWith('`')) return <code key={i}>{part.slice(1, -1)}</code>
    if (part.startsWith('**') && part.endsWith('**')) return <strong key={i}>{part.slice(2, -2)}</strong>
    const link = part.match(/^\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)$/)
    if (link) return <a key={i} href={link[2]} target="_blank" rel="noopener noreferrer">{link[1]}</a>
    return part
  })
}

export function ChatProse({ text }: { text: string }) {
  const blocks: ReactNode[] = []
  const lines = text.split('\n')
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!
    if (!line.trim()) continue
    if (line.startsWith('```')) {
      const code: string[] = []
      while (++i < lines.length && !lines[i]!.startsWith('```')) code.push(lines[i]!)
      blocks.push(<pre key={i}><code>{code.join('\n')}</code></pre>)
    } else if (/^#{1,3} /.test(line)) {
      blocks.push(<h4 key={i}>{inline(line.replace(/^#{1,3} /, ''))}</h4>)
    } else if (/^\s*(?:[-*]|\d+\.) /.test(line)) {
      const items: ReactNode[] = []
      const ordered = /^\s*\d+\./.test(line)
      do { items.push(<li key={i}>{inline(lines[i]!.replace(/^\s*(?:[-*]|\d+\.) /, ''))}</li>); i++ } while (i < lines.length && /^\s*(?:[-*]|\d+\.) /.test(lines[i]!))
      blocks.push(ordered ? <ol key={i}>{items}</ol> : <ul key={i}>{items}</ul>); i--
    } else {
      const paragraph = [line]
      while (i + 1 < lines.length && lines[i + 1]!.trim() && !/^(?:#{1,3} |```|\s*(?:[-*]|\d+\.) )/.test(lines[i + 1]!)) paragraph.push(lines[++i]!)
      blocks.push(<p key={i}>{inline(paragraph.join('\n'))}</p>)
    }
  }
  return <div className="chat-prose">{blocks}</div>
}

export function ChatWork({ steps, live = false }: { steps: ChatStep[]; live?: boolean }) {
  const [expanded, setExpanded] = useState<boolean>()
  const [now, setNow] = useState(() => Date.now())
  const running = steps.some(step => step.status === 'running' || step.status === 'queued')
  useEffect(() => {
    if (!running || !live) return
    const timer = window.setInterval(() => setNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [running, live])
  if (!steps.length) return null
  const open = expanded ?? (running && live)
  const failed = steps.filter(step => step.status === 'failed').length
  const children = steps.filter(step => ['query_widget', 'catalog_survey', 'draft_meaning'].includes(step.kind)).length
  const finished = steps.filter(step => step.status === 'complete').length
  return <div className="chat-work">
    <button type="button" className="chat-work-toggle" aria-expanded={open} onClick={() => setExpanded(!open)}>
      {running && live ? <LoaderCircle size={13} className="busy-mark" /> : failed ? <TriangleAlert size={13} /> : <CheckCheck size={13} />}
      <span>{running && live ? 'Working' : failed ? 'Completed with issues' : 'Activity'}<small>{children ? `${children} workers · ` : ''}{finished}/{steps.length} steps</small></span>
      {open ? <ChevronDown size={13} /> : <ChevronRight size={13} />}
    </button>
    {open ? <ol className="chat-work-steps" aria-label="Response activity">{steps.map(step => {
      const seconds = Math.max(0, Math.floor(((step.finished_at ? Date.parse(step.finished_at) : now) - Date.parse(step.started_at)) / 1000))
      return <li key={step.id} data-status={step.status}>
        {step.status === 'running' && live ? <LoaderCircle size={13} className="busy-mark" /> : step.status === 'failed' ? <TriangleAlert size={13} /> : step.status === 'cancelled' ? <CircleStop size={13} /> : ['query_widget', 'catalog_survey', 'draft_meaning'].includes(step.kind) ? <GitBranch size={13} /> : <Check size={13} />}
        <div><strong>{step.label}</strong><small>{step.detail || (['query_widget', 'catalog_survey', 'draft_meaning'].includes(step.kind) ? step.kind === 'query_widget' ? 'Independent data query' : 'Catalog research and draft preparation' : 'Workspace operation')}</small></div>
        <span>{step.status === 'complete' ? 'Done' : step.status === 'running' && !live ? 'Interrupted' : step.status}<small>{Number.isFinite(seconds) ? `${seconds}s` : ''}</small></span>
      </li>
    })}</ol> : null}
  </div>
}

export function ChatMessageActions({ text, model, onReuse }: { text: string; model?: string | undefined; onReuse?: (() => void) | undefined }) {
  const [copied, setCopied] = useState(false)
  const [error, setError] = useState(false)
  return <div className="chat-message-actions">
    <IconButton size="icon-compact" aria-label="Copy message" onClick={() => { void navigator.clipboard.writeText(text).then(() => { setCopied(true); setError(false) }).catch(() => setError(true)) }}>{copied ? <Check size={12} /> : <Copy size={12} />}</IconButton>
    {onReuse ? <IconButton size="icon-compact" aria-label="Edit and resend question" onClick={onReuse}><CornerDownLeft size={13} /></IconButton> : null}
    <small role="status">{error ? 'Could not copy. Select the text to copy it.' : copied ? 'Copied' : model}</small>
  </div>
}
