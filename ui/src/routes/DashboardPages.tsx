import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate, useParams, useRouterState } from '@tanstack/react-router'
import { AlignLeft, ArrowDown, ArrowUp, BarChart3, ChevronRight, Download, House, LayoutDashboard, MoreHorizontal, Pencil, Plus, RefreshCw, Search, Trash2 } from 'lucide-react'
import { useEffect, useMemo, useState, type FormEvent, type ReactNode } from 'react'
import { Select } from '../components/FormControls'
import { Button } from '../components/Button'
import { ConfirmCard } from '../components/ConfirmCard'
import { ConnectionCard } from '../components/ConnectionCard'
import { DashboardGrid } from '../components/DashboardGrid'
import { panelSize, syncDashboardDefinitions, type LayoutChange } from '../lib/dashboard-layout'
import { DashboardPanelEditor, DashboardText } from '../components/DashboardPanelEditor'
import { SharingPanel } from '../components/SharingPanel'
import { EmptyState, ErrorState, LoadingState, WidgetFrame } from '../components/States'
import { Text } from '../components/Text'
import { WidgetRenderer } from '../components/WidgetRenderer'
import { createDashboard, deleteDashboard, deleteDashboardWidget, exportDashboardWidget, getDashboard, getDashboardHome, listDashboards, moveDashboardWidget, refreshDashboardWidget, renameDashboard, setDashboardHome, type Dashboard, type DashboardLayout, type DashboardPanelInput, type DashboardWidget, type UiContext } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import { useUiScreen } from '../lib/ui-context'

type DashboardDetail = { dashboard: Dashboard; widgets: DashboardWidget[] }

export function DashboardHomePage() {
  const { token } = useAuth()
  const navigate = useNavigate()
  const chat = useRouterState({ select: (state) => state.location.search.chat })
  const home = useQuery({ queryKey: ['dashboard-home-initialize', token], queryFn: () => getDashboardHome(token, true), enabled: Boolean(token), retry: false, gcTime: 0, refetchOnWindowFocus: false })
  useEffect(() => { if (home.data?.dashboard_id) void navigate({ to: '/dashboards/$dashboardId', params: { dashboardId: home.data.dashboard_id }, search: { chat }, replace: true }) }, [home.data, navigate, chat])
  return <div className="page dashboard-page"><div className="dashboard-heading"><LayoutDashboard size={22} /><h1>Your workspace</h1></div>{!token ? <ConnectionCard /> : home.error ? <ErrorState {...presentError(home.error)} onRetry={() => void home.refetch()} /> : <LoadingState label="Opening your home dashboard" rows={4} />}</div>
}

function useDashboardDefault() {
  const { token } = useAuth()
  const queryClient = useQueryClient()
  const home = useQuery({ queryKey: ['dashboard-home', token], queryFn: () => getDashboardHome(token), enabled: Boolean(token), retry: false })
  const change = useMutation({ mutationFn: (id: string) => setDashboardHome(token, id, home.data?.revision ?? 0), onSuccess: (next) => queryClient.setQueryData(['dashboard-home', token], next) })
  return { home, change }
}

export function DashboardsPage() {
  const { token } = useAuth()
  const { publish } = useUiScreen()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [creating, setCreating] = useState(false)
  const [search, setSearch] = useState('')
  const [limit, setLimit] = useState(25)
  const { home, change } = useDashboardDefault()
  useEffect(() => { publish({ version: 'ui-context-v1', route: '/dashboards', search: {}, edge_filter: 'all', visible_node_ids: [], in_view: { visible_collection_ids: [], visible_widgets: [] }, focus: { kind: 'none' } }) }, [publish])
  const dashboards = useQuery({ queryKey: ['dashboards', token], queryFn: () => listDashboards(token), enabled: Boolean(token), retry: false })
  const create = useMutation({ mutationFn: ({ name, description }: { name: string; description: string }) => createDashboard(token, name, description), onSuccess: async (dashboard) => { await queryClient.invalidateQueries({ queryKey: ['dashboards', token] }); await navigate({ to: '/dashboards/$dashboardId', params: { dashboardId: dashboard.id } }) } })
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const data = new FormData(event.currentTarget)
    create.mutate({ name: formText(data, 'name').trim(), description: formText(data, 'description').trim() })
  }
  const items = (dashboards.data?.dashboards ?? []).filter((item) => `${item.name} ${item.description}`.toLowerCase().includes(search.toLowerCase()))
  const error = dashboards.error ?? create.error ?? change.error
  return <div className="page dashboards-page">
    <div className="dashboard-breadcrumb"><Link to="/">Home</Link><ChevronRight size={13} /><span>Dashboards</span></div>
    <header className="dashboard-library-heading"><div><h1>Dashboards</h1><Text>A shared view of the data that matters to you.</Text></div><Button onClick={() => setCreating(true)} disabled={!token}><Plus size={15} />New dashboard</Button></header>
    {!token ? <ConnectionCard /> : null}
    {creating ? <form className="dashboard-create" onSubmit={submit}><input name="name" aria-label="Dashboard name" placeholder="Operations overview" autoFocus required maxLength={200} /><input name="description" aria-label="Dashboard description" placeholder="Optional description" maxLength={1024} /><Button disabled={create.isPending}>Create</Button><Button type="button" variant="ghost" onClick={() => setCreating(false)}>Cancel</Button></form> : null}
    <div className="dashboard-library-tools"><label><Search size={16} /><input aria-label="Search dashboards" placeholder="Search dashboards…" value={search} onChange={(event) => { setSearch(event.target.value); setLimit(25) }} /></label><span>{items.length} dashboard{items.length === 1 ? '' : 's'}</span></div>
    {error ? <ErrorState {...presentError(error)} onRetry={() => { void dashboards.refetch(); void home.refetch() }} /> : null}
    {dashboards.isPending && token ? <LoadingState label="Loading dashboards" rows={3} /> : null}
    {dashboards.data && items.length === 0 ? <EmptyState title={search ? 'No matching dashboards' : 'Build your first dashboard'} description={search ? 'Try another name or description.' : 'Combine metrics, charts, tables and notes in one place.'} action={!search ? <Button onClick={() => setCreating(true)}><Plus size={15} />New dashboard</Button> : undefined} /> : null}
    {items.length ? <div className="dashboard-library"><div className="dashboard-library-labels"><span>Name</span><span>Panels</span><span>Updated</span><span>Home</span></div>{items.slice(0, limit).map((dashboard) => <article key={dashboard.id}><Link to="/dashboards/$dashboardId" params={{ dashboardId: dashboard.id }}><span className="dashboard-library-icon"><LayoutDashboard size={18} /></span><div><strong>{dashboard.name}</strong><Text>{dashboard.description || 'No description'}{dashboard.access_role !== 'owner' && dashboard.owner_user_id ? ` · Shared by ${dashboard.owner_user_id}` : ''}</Text></div></Link><span className="dashboard-library-count">{dashboard.widget_count}</span><time dateTime={dashboard.updated_at}>{relativeAge(dashboard.updated_at)}</time><Button size="icon" variant="ghost" aria-label={home.data?.dashboard_id === dashboard.id ? `${dashboard.name} is your home dashboard` : `Make ${dashboard.name} your home dashboard`} title="Use as your home dashboard" aria-pressed={home.data?.dashboard_id === dashboard.id} disabled={!home.data || change.isPending} onClick={() => change.mutate(dashboard.id)}><House size={16} /></Button></article>)}</div> : null}
    {items.length > limit ? <Button variant="secondary" onClick={() => setLimit((value) => value + 25)}>Show more dashboards</Button> : null}
  </div>
}

export function DashboardPage() {
  const params = useParams({ strict: false })
  const dashboardId = 'dashboardId' in params && typeof params.dashboardId === 'string' ? params.dashboardId : ''
  return <DashboardWorkspace key={dashboardId} dashboardId={dashboardId} />
}

function DashboardWorkspace({ dashboardId }: { dashboardId: string }) {
  const { token } = useAuth()
  const { publish, snapshot } = useUiScreen()
  const queryClient = useQueryClient()
  const navigate = useNavigate()
  const { home, change } = useDashboardDefault()
  const [confirmDelete, setConfirmDelete] = useState(false)
  const [renaming, setRenaming] = useState(false)
  const [editor, setEditor] = useState<{ widget?: DashboardWidget; kind?: DashboardPanelInput['kind'] }>()
  const queryKey = ['dashboard', token, dashboardId]
  const dashboard = useQuery({ queryKey, queryFn: () => getDashboard(token, dashboardId), enabled: Boolean(token && dashboardId), retry: false, refetchOnWindowFocus: false })
  const library = useQuery({ queryKey: ['dashboards', token], queryFn: () => listDashboards(token), enabled: Boolean(token), retry: false })
  // Layout/metadata mutations don't re-run every neighbor's potentially metered
  // query. Merge fresh definitions with the already loaded panel results.
  async function syncDefinitions(saved?: DashboardWidget) { await syncDashboardDefinitions(queryClient, token, dashboardId, saved) }
  const move = useMutation({
    mutationFn: ({ widget, change }: { widget: DashboardWidget; change: LayoutChange }) => moveDashboardWidget(token, dashboardId, widget.id, widget.revision, change.target_index ?? widget.layout.order, change.layout_hint, { width: change.width, height: change.height, expected_dashboard_revision: dashboard.data!.dashboard.revision }),
    onSuccess: () => syncDefinitions(),
    onError: () => syncDefinitions(),
  })
  const remove = useMutation({ mutationFn: (widget: DashboardWidget) => deleteDashboardWidget(token, dashboardId, widget.id, widget.revision), onSuccess: () => syncDefinitions() })
  const rename = useMutation({ mutationFn: ({ name, description }: { name: string; description: string }) => renameDashboard(token, dashboard.data!.dashboard, name, description), onSuccess: async () => { await syncDefinitions(); setRenaming(false) } })
  const refresh = useMutation({ mutationFn: (widget: DashboardWidget) => refreshDashboardWidget(token, dashboardId, widget.id), onSuccess: (updated) => { queryClient.setQueryData<DashboardDetail>(queryKey, (current) => current ? { ...current, widgets: current.widgets.map((widget) => widget.id === updated.id ? updated : widget) } : current) } })
  const exportWidget = useMutation({ mutationFn: (widget: DashboardWidget) => exportDashboardWidget(token, dashboardId, widget.id), onSuccess: (blob) => { const href = URL.createObjectURL(blob); const anchor = document.createElement('a'); anchor.href = href; anchor.download = 'dashboard-widget.json'; anchor.click(); window.setTimeout(() => URL.revokeObjectURL(href), 0) } })
  const removeDashboard = useMutation({ mutationFn: () => deleteDashboard(token, dashboardId, dashboard.data!.dashboard.revision), onSuccess: async () => { await Promise.all([queryClient.invalidateQueries({ queryKey: ['dashboards', token] }), queryClient.invalidateQueries({ queryKey: ['dashboard-home', token] })]); await navigate({ to: '/dashboards' }) } })
  const baseContext = useMemo<UiContext>(() => ({ version: 'ui-context-v1', route: `/dashboards/${dashboardId}`, search: {}, edge_filter: 'all', visible_node_ids: [], in_view: { ...(dashboard.data ? { dashboard: { id: dashboard.data.dashboard.id, name: dashboard.data.dashboard.name, kind: 'dashboard' } } : {}), visible_collection_ids: [], visible_widgets: (dashboard.data?.widgets ?? []).map((widget) => ({ id: widget.id, name: widget.name, kind: 'dashboard_widget' })) }, focus: { kind: 'none' } }), [dashboard.data, dashboardId])
  useEffect(() => { publish(baseContext) }, [baseContext, publish])
  function focus(widget: DashboardWidget) { if (snapshot.focus.kind !== 'dashboard_widget' || snapshot.focus.card?.id !== widget.id) publish({ ...baseContext, focus: { kind: 'dashboard_widget', card: { id: widget.id, name: widget.name, kind: 'dashboard_widget' } } }) }

  const canEdit = dashboard.data?.dashboard.can_edit !== false && Boolean(dashboard.data)
  const error = dashboard.error ?? move.error ?? remove.error ?? refresh.error ?? exportWidget.error ?? removeDashboard.error ?? rename.error ?? change.error
  const item = dashboard.data?.dashboard
  const isHome = home.data?.dashboard_id === dashboardId
  return <div className="page dashboard-page">
    <div className="dashboard-breadcrumb"><Link to="/dashboards">Dashboards</Link><ChevronRight size={13} /><select aria-label="Switch dashboard" value={dashboardId} onChange={(event) => void navigate({ to: '/dashboards/$dashboardId', params: { dashboardId: event.target.value } })}>{!library.data?.dashboards.some((entry) => entry.id === dashboardId) ? <option value={dashboardId}>{item?.name ?? 'Dashboard'}</option> : null}{library.data?.dashboards.map((entry) => <option key={entry.id} value={entry.id}>{entry.name}</option>)}</select></div>
    <header className="dashboard-heading"><LayoutDashboard size={22} /><div><h1>{item?.name ?? 'Dashboard'}</h1>{item?.description ? <Text>{item.description}</Text> : null}</div>{item ? <Button variant="ghost" size="icon" aria-label={isHome ? 'This is your home dashboard' : 'Make default dashboard'} title={isHome ? 'Your home dashboard' : 'Open this dashboard when you arrive'} aria-pressed={isHome} onClick={() => change.mutate(dashboardId)} disabled={!home.data || change.isPending}><House size={17} /></Button> : null}<span className="dashboard-heading-spacer" />{item ? <SharingPanel artifactType="dashboard" artifactID={item.id} ownerUserID={item.owner_user_id} accessRole={item.access_role ?? 'owner'} /> : null}</header>
    {!token ? <ConnectionCard /> : null}
    <div className="dashboard-toolbar"><span>{item ? `${item.widget_count} panels` : 'Loading dashboard…'}{isHome ? <span className="dashboard-home-label"><House size={12} />Home dashboard</span> : null}</span><div><Button variant="secondary" onClick={() => void dashboard.refetch()} disabled={dashboard.isFetching || !item}><RefreshCw size={14} className={dashboard.isFetching ? 'busy-mark' : undefined} />Refresh all</Button>{canEdit ? <><details className="dashboard-menu"><summary aria-label="Dashboard options"><MoreHorizontal size={18} /></summary><div><button onClick={() => setRenaming(true)}><Pencil size={14} />Rename dashboard</button><button onClick={() => setConfirmDelete(true)}><Trash2 size={14} />Delete dashboard</button></div></details><Button onClick={() => setEditor({})}><Plus size={15} />Add panel</Button></> : null}</div></div>
    {renaming && item ? <form className="dashboard-create" onSubmit={(event) => { event.preventDefault(); const data = new FormData(event.currentTarget); rename.mutate({ name: formText(data, 'name'), description: formText(data, 'description') }) }}><input name="name" aria-label="Dashboard name" defaultValue={item.name} required maxLength={200} /><input name="description" aria-label="Dashboard description" defaultValue={item.description} maxLength={1024} /><Button disabled={rename.isPending}>Save dashboard</Button><Button type="button" variant="ghost" onClick={() => setRenaming(false)}>Cancel</Button></form> : null}
    {confirmDelete && item ? <ConfirmCard title={`Delete ${item.name}?`} description={`This removes its ${item.widget_count} panels. Other dashboards and the original chat results are kept.`} confirmLabel="Delete dashboard" danger busy={removeDashboard.isPending} onCancel={() => setConfirmDelete(false)} onConfirm={() => removeDashboard.mutate()} /> : null}
    {dashboard.isPending && token ? <LoadingState label="Loading dashboard panels" rows={5} /> : null}
    {error ? <ErrorState {...presentError(error)} onRetry={() => { void dashboard.refetch(); void home.refetch() }} /> : null}
    {item && dashboard.data?.widgets.length === 0 ? <div className="dashboard-empty" data-state="empty"><div className="dashboard-empty-glyph"><BarChart3 size={32} /></div><h2>Start with a question</h2><Text>Add a metric, table or chart to bring your data into focus.<br />Use text panels to tell the story around it.</Text>{canEdit ? <div><Button onClick={() => setEditor({})}><Plus size={15} />Add your first panel</Button><Button variant="secondary" onClick={() => setEditor({ kind: 'text' })}><AlignLeft size={15} />Add text</Button></div> : <Text>This dashboard has no panels yet.</Text>}</div> : null}
    {dashboard.data?.widgets.length ? <DashboardGrid widgets={dashboard.data.widgets} name={dashboard.data.dashboard.name} canEdit={canEdit} busy={move.isPending || remove.isPending || dashboard.isFetching} onFocus={focus} onChange={(widget, change) => move.mutateAsync({ widget, change })}>{(widget, index, dragHandle) => {
      const actions = <DashboardWidgetActions widget={widget} canEdit={canEdit} busy={move.isPending || remove.isPending} refreshing={refresh.isPending && refresh.variables?.id === widget.id} onRefresh={() => refresh.mutate(widget)} onExport={() => exportWidget.mutate(widget)} onEdit={() => setEditor({ widget })} dragHandle={dragHandle} onRemove={() => remove.mutate(widget)} onMove={(offset) => move.mutate({ widget, change: { target_index: index + offset } })} onResize={(size) => move.mutate({ widget, change: { layout_hint: size } })} onDimensions={(change) => move.mutate({ widget, change })} first={index === 0} last={index === dashboard.data.widgets.length - 1} />
      return <>
        {widget.component.kind === 'text' ? <WidgetFrame title={widget.name} action={actions}><DashboardText text={widget.component.text} /></WidgetFrame> : widget.state === 'ready' && widget.render ? <WidgetRenderer widget={widget.render} onFocus={() => focus(widget)} action={actions} /> : <WidgetFrame title={widget.name} action={actions}><div onPointerEnter={() => focus(widget)} className="dashboard-panel-error"><ErrorState title={`${widget.name} could not load`} reason={widget.error ?? 'This panel has not loaded yet.'} onRetry={() => refresh.mutate(widget)} /></div></WidgetFrame>}
        {widget.component.kind !== 'text' ? <small className="dashboard-binding">{widget.queries[0]?.refresh_policy === 'retained_snapshot' ? 'Saved snapshot' : 'Current data'} · Updated {relativeAge(widget.last_successful_at)}</small> : null}
      </>
    }}</DashboardGrid> : null}
    {editor ? <DashboardPanelEditor dashboardID={dashboardId} widget={editor.widget} initialKind={editor.kind} onClose={() => setEditor(undefined)} onSaved={syncDefinitions} /> : null}
  </div>
}

function DashboardWidgetActions({ widget, canEdit, busy, refreshing, onRefresh, onExport, onEdit, dragHandle, onRemove, onMove, onResize, onDimensions, first, last }: { widget: DashboardWidget; canEdit: boolean; busy: boolean; refreshing: boolean; onRefresh: () => void; onExport: () => void; onEdit: () => void; dragHandle: ReactNode; onRemove: () => void; onMove: (offset: number) => void; onResize: (hint: DashboardLayout['hint']) => void; onDimensions: (change: LayoutChange) => void; first: boolean; last: boolean }) {
  const preset = panelSize(widget.layout.hint)
  const custom = preset.width !== widget.layout.width || preset.height !== widget.layout.height
  return <div className="dashboard-widget-actions">{canEdit ? <>{dragHandle}<Button variant="ghost" size="icon-compact" aria-label={`Edit ${widget.name}`} onClick={onEdit} disabled={busy}><Pencil size={13} /></Button></> : null}<details className="dashboard-menu"><summary aria-label={`Options for ${widget.name}`}><MoreHorizontal size={16} /></summary><div>{widget.component.kind !== 'text' ? <button onClick={onRefresh} disabled={refreshing}><RefreshCw size={14} />Refresh panel</button> : null}<button onClick={onExport}><Download size={14} />Export panel</button>{canEdit ? <><label>Size<Select aria-label={`Size of ${widget.name}`} value={custom ? 'custom' : widget.layout.hint} disabled={busy} onChange={(event) => onResize(event.target.value as DashboardLayout['hint'])}>{custom ? <option value="custom" disabled>Custom · {widget.layout.width} × {widget.layout.height}</option> : null}<option value="kpi">Compact</option><option value="half">Standard</option><option value="full">Wide</option></Select></label><label>Width<Select aria-label={`Width of ${widget.name}`} value={widget.layout.width} disabled={busy} onChange={event => onDimensions({ width: Number(event.target.value) })}>{Array.from({ length: 10 }, (_, index) => <option key={index + 3} value={index + 3}>{index + 3} / 12 columns</option>)}</Select></label><label>Height<Select aria-label={`Height of ${widget.name}`} value={widget.layout.height} disabled={busy} onChange={event => onDimensions({ height: Number(event.target.value) })}>{Array.from({ length: 12 }, (_, index) => <option key={index + 1} value={index + 1}>{index + 1} {index ? 'rows' : 'row'}</option>)}</Select></label><button disabled={busy || first} onClick={() => onMove(-1)}><ArrowUp size={14} />Move earlier</button><button disabled={busy || last} onClick={() => onMove(1)}><ArrowDown size={14} />Move later</button><button disabled={busy} onClick={onRemove}><Trash2 size={14} />Remove panel</button></> : null}</div></details></div>
}

function relativeAge(value?: string) {
  if (!value) return 'not yet'
  const elapsed = Math.max(0, Date.now() - Date.parse(value))
  if (!Number.isFinite(elapsed)) return 'unknown'
  const minutes = Math.floor(elapsed / 60_000)
  if (minutes < 1) return 'just now'
  if (minutes < 60) return `${minutes}m ago`
  const hours = Math.floor(minutes / 60)
  return hours < 24 ? `${hours}h ago` : `${Math.floor(hours / 24)}d ago`
}

function formText(data: FormData, key: string) {
  const value = data.get(key)
  return typeof value === 'string' ? value : ''
}
