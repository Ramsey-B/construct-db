import { Link, Outlet, useRouterState } from '@tanstack/react-router'
import { BarChart3, BookOpen, Brain, Command as CommandIcon, Database, House, Menu, MessageSquareText, Settings2, Sparkles } from 'lucide-react'
import { useEffect, useState, type CSSProperties, type KeyboardEvent as ReactKeyboardEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getSession } from '../lib/api'
import { useAuth } from '../lib/auth'
import { Button } from './Button'
import { ChatDock } from './ChatDock'
import { CommandPalette } from './CommandPalette'
import { ErrorBoundary } from './ErrorBoundary'
import { UiScreenProvider } from '../lib/ui-context'

const navigation = [
  { label: 'Home', to: '/', icon: House },
  { label: 'Catalog', to: '/catalog', icon: Database },
  { label: 'Dashboards', to: '/dashboards', icon: BarChart3 },
  { label: 'Memory', to: '/memory', icon: Brain },
  { label: 'Skills', to: '/skills', icon: BookOpen },
] as const

export function AppShell() {
  const [paletteOpen, setPaletteOpen] = useState(false)
  const [chatCollapsed, setChatCollapsed] = useState(() => sessionStorage.getItem('constructdb-chat-open') !== 'true')
  const [chatWidth, setChatWidth] = useState(380)
  const chatSearch = useRouterState({ select: (state) => (state.location.search as { chat?: string }).chat })
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const { token, disconnect } = useAuth()
  const session = useQuery({ queryKey: ['session', token], queryFn: () => getSession(token), enabled: token.length > 0, retry: false })

  useEffect(() => {
    if (chatSearch) { setChatCollapsed(false); sessionStorage.setItem('constructdb-chat-open', 'true') }
  }, [chatSearch])
  useEffect(() => { const open = () => { setChatCollapsed(false); document.querySelector<HTMLTextAreaElement>('.composer textarea')?.focus() }; window.addEventListener('open-agent', open); return () => window.removeEventListener('open-agent', open) }, [])

  // Keyboard shortcuts synchronize an external browser event source.
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (!(event.metaKey || event.ctrlKey)) return
      const key = event.key.toLowerCase()
      if (key === 'k') {
        event.preventDefault()
        setPaletteOpen((open) => !open)
      }
      if (key === 'l') {
        event.preventDefault()
        setChatCollapsed((collapsed) => !collapsed)
      }
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [])

  function shellKeyDown(event: ReactKeyboardEvent) {
    if (event.key === 'Escape') setPaletteOpen(false)
  }

  return (
    <UiScreenProvider>
    <div className="app-shell" data-catalog={pathname === '/catalog' || undefined} data-chat-collapsed={chatCollapsed || undefined} data-mobile-chat={!chatCollapsed || undefined} style={{ '--chat-width': `${chatWidth}px` } as CSSProperties} onKeyDown={shellKeyDown}>
      <aside className="nav-rail">
        <div className="brand"><span><Sparkles size={18} /></span><div><strong>ConstructDB</strong><small>Knowledge workspace</small></div></div>
        <nav aria-label="Primary navigation">
          {navigation.map(({ label, to, icon: Icon }) => <Link key={to} to={to} aria-label={label} title={label} activeOptions={{ exact: to === '/' }} activeProps={{ 'data-active': true }}><Icon size={18} /><span>{label}</span></Link>)}
        <button className="nav-chat" title="Chat" aria-label="Open chat" onClick={() => setChatCollapsed(!chatCollapsed)}><MessageSquareText size={18} /><span>Chat</span></button></nav>
        <div className="nav-bottom">
          <Link to="/settings/models" aria-label="Settings" title="Settings"><Settings2 size={18} /><span>Settings</span></Link>
          <Link to="/settings/usage" aria-label="Usage" title="Usage"><BarChart3 size={18} /><span>Usage</span></Link>
          <button aria-label="Commands" title="Commands" onClick={() => setPaletteOpen(true)}><CommandIcon size={18} /><span>Commands</span><kbd>⌘K</kbd></button>
          <div className="session-chip">
            <span className={session.isSuccess ? 'status-dot online' : 'status-dot'} />
            <div><strong>{session.data?.user_id ?? (token ? 'Connecting…' : 'Local session')}</strong><small>{session.data?.tenant_id ?? (token ? 'Checking token' : 'Not connected')}</small></div>
            {token ? <button onClick={disconnect} aria-label="Disconnect">×</button> : null}
          </div>
        </div>
      </aside>

      <header className="mobile-header"><Button variant="ghost" size="icon" aria-label="Open navigation"><Menu size={20} /></Button><div className="brand"><span><Sparkles size={16} /></span><strong>ConstructDB</strong></div><Button variant="ghost" size="icon" onClick={() => setPaletteOpen(true)} aria-label="Open commands"><CommandIcon size={19} /></Button></header>

      <main className="workspace-main"><ErrorBoundary area="Workspace"><Outlet /></ErrorBoundary></main>
      <ErrorBoundary area="Agent"><ChatDock collapsed={chatCollapsed && !!chatCollapsed} onExpand={() => { setChatCollapsed(false); sessionStorage.setItem('constructdb-chat-open', 'true') }} onCollapse={() => { setChatCollapsed(true); sessionStorage.removeItem('constructdb-chat-open') }} onResize={setChatWidth} /></ErrorBoundary>

      <nav className="mobile-tabs" aria-label="Mobile navigation">
        <Link to="/" activeOptions={{ exact: true }} onClick={() => setChatCollapsed(true)}><House size={20} /><span>Home</span></Link>
        <button onClick={() => setChatCollapsed(!chatCollapsed)}><MessageSquareText size={20} /><span>Chat</span></button>
        <Link to="/catalog" search={{ edges: 'all' }} activeOptions={{ exact: true }} onClick={() => setChatCollapsed(true)}><Database size={20} /><span>Catalog</span></Link>
        <Link to="/dashboards" onClick={() => setChatCollapsed(true)}><BarChart3 size={20} /><span>Dashboards</span></Link>
      </nav>
      <CommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} />
    </div>
    </UiScreenProvider>
  )
}
