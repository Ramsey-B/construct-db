import { GripVertical, MoveDiagonal2 } from 'lucide-react'
import { useEffect, useRef, useState, type CSSProperties, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react'
import type { DashboardWidget } from '../lib/api'
import { previewDashboardLayout, type LayoutChange } from '../lib/dashboard-layout'
import { IconButton } from './Button'

type Gesture = { scrollTop: number; scroller: HTMLElement | null; pointerX: number; pointerY: number; id: string; mode: 'move' | 'resize'; x: number; y: number; columnStep: number; rowStep: number; mobile: boolean; moved: boolean; widgets: DashboardWidget[]; change: LayoutChange; rects: Array<{ id: string; x: number; y: number; width: number; height: number }> }

export function DashboardGrid({ widgets, canEdit, busy, name, onChange, onFocus, children }: {
  widgets: DashboardWidget[]; canEdit: boolean; busy: boolean; name: string
  onChange: (widget: DashboardWidget, change: LayoutChange) => Promise<unknown>
  onFocus: (widget: DashboardWidget) => void
  children: (widget: DashboardWidget, index: number, dragHandle: ReactNode) => ReactNode
}) {
  const grid = useRef<HTMLDivElement>(null)
  const gesture = useRef<Gesture | null>(null)
  const [preview, setPreview] = useState<{ items: DashboardWidget[]; id: string; mode: string } | null>(null)
  const [announcement, setAnnouncement] = useState('')
  function cancel() { gesture.current = null; setPreview(null); setAnnouncement('Layout change cancelled.') }
  useEffect(() => {
    function escape(event: globalThis.KeyboardEvent) { if (event.key === 'Escape' && gesture.current) { event.preventDefault(); gesture.current = null; setPreview(null); setAnnouncement('Layout change cancelled.') } }
    document.addEventListener('keydown', escape)
    return () => { document.removeEventListener('keydown', escape); gesture.current = null }
  }, [])
  async function save(widget: DashboardWidget, change: LayoutChange) {
    try { await onChange(widget, change); setAnnouncement(`Layout saved for ${widget.name}.`) }
    catch { setAnnouncement('Layout could not be saved. Review the error and try again.') }
    finally { setPreview(null) }
  }
  function start(event: PointerEvent<HTMLButtonElement>, widget: DashboardWidget, mode: Gesture['mode']) {
    if (!canEdit || busy || event.button !== 0 || !grid.current) return
    event.preventDefault(); onFocus(widget)
    const style = getComputedStyle(grid.current)
    const mobile = window.matchMedia('(max-width: 767px)').matches
    const rects = Array.from(grid.current.querySelectorAll<HTMLElement>(':scope > article')).map(element => { const rect = element.getBoundingClientRect(); return { id: element.dataset.widgetId!, x: rect.x, y: rect.y, width: rect.width, height: rect.height } })
    const scroller = grid.current.closest<HTMLElement>('.workspace-main')
    gesture.current = { scroller, scrollTop: scroller?.scrollTop ?? 0, pointerX: event.clientX, pointerY: event.clientY, id: widget.id, mode, x: event.clientX, y: event.clientY, columnStep: (grid.current.clientWidth + parseFloat(style.columnGap)) / 12, rowStep: mobile ? 82 : parseFloat(style.gridAutoRows) + parseFloat(style.rowGap), mobile, moved: false, widgets, change: {}, rects }
    grid.current.setPointerCapture(event.pointerId)
    const started = gesture.current
    function autoScroll() {
      if (gesture.current !== started) return
      if (started.moved && scroller && started.mode === 'move') {
        const bounds = scroller.getBoundingClientRect()
        const direction = started.pointerY > bounds.bottom - 40 ? 1 : started.pointerY < bounds.top + 40 ? -1 : 0
        const previous = scroller.scrollTop
        if (direction) scroller.scrollTop += direction * 10
        if (scroller.scrollTop !== previous) updateGesture(started.pointerX, started.pointerY)
      }
      requestAnimationFrame(autoScroll)
    }
    requestAnimationFrame(autoScroll)
  }
  function updateGesture(clientX: number, clientY: number) {
    const active = gesture.current
    if (!active || busy) return
    active.pointerX = clientX; active.pointerY = clientY
    const scrollDelta = (active.scroller?.scrollTop ?? 0) - active.scrollTop
    const dx = clientX - active.x, dy = clientY - active.y + scrollDelta
    if (!active.moved && Math.hypot(dx, dy) < 5) return
    active.moved = true
    const widget = active.widgets.find(item => item.id === active.id)!
    if (active.mode === 'resize') {
      active.change = { width: active.mobile ? widget.layout.width : Math.max(3, Math.min(12, widget.layout.width + Math.round(dx / active.columnStep))), height: Math.max(1, Math.min(12, widget.layout.height + Math.round(dy / active.rowStep))) }
    } else {
      // Stable starting slots prevent the target oscillating as the preview repacks.
      const nearest = active.rects.reduce((best, rect) => {
        const distance = Math.hypot(Math.max(rect.x - clientX, 0, clientX - rect.x - rect.width), Math.max(rect.y - scrollDelta - clientY, 0, clientY - rect.y + scrollDelta - rect.height))
        return distance < best.distance ? { id: rect.id, distance } : best
      }, { id: active.id, distance: Infinity })
      active.change = { target_index: active.widgets.findIndex(item => item.id === nearest.id) }
    }
    const items = previewDashboardLayout(active.widgets, active.id, active.change)
    setPreview({ items, id: active.id, mode: active.mode })
    const layout = items.find(item => item.id === active.id)!.layout
    setAnnouncement(`${widget.name}: position ${layout.order + 1}, ${layout.width} columns wide, ${layout.height} rows tall.`)
  }
  function finish(event: PointerEvent<HTMLDivElement>) {
    const active = gesture.current
    gesture.current = null
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId)
    if (!active?.moved || busy) { setPreview(null); return }
    const widget = active.widgets.find(item => item.id === active.id)!
    void save(widget, active.change)
  }
  function keyboard(event: KeyboardEvent<HTMLButtonElement>, widget: DashboardWidget, mode: Gesture['mode']) {
    if (busy || !canEdit || !['ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return
    if (mode === 'resize' && ['Home', 'End'].includes(event.key)) return
    event.preventDefault()
    const change: LayoutChange = mode === 'move' ? { target_index: event.key === 'Home' ? 0 : event.key === 'End' ? widgets.length - 1 : Math.max(0, Math.min(widgets.length - 1, widget.layout.order + (['ArrowUp', 'ArrowLeft'].includes(event.key) ? -1 : 1))) } : ['ArrowLeft', 'ArrowRight'].includes(event.key) ? { width: Math.max(3, Math.min(12, widget.layout.width + (event.key === 'ArrowLeft' ? -1 : 1))) } : { height: Math.max(1, Math.min(12, widget.layout.height + (event.key === 'ArrowUp' ? -1 : 1))) }
    void save(widget, change)
  }
  function handle(widget: DashboardWidget, mode: Gesture['mode']) {
    return <IconButton size="icon-compact" className={mode === 'move' ? 'dashboard-drag-handle' : 'dashboard-resize-handle'} aria-label={`${mode === 'move' ? 'Move' : 'Resize'} ${widget.name}`} title={mode === 'move' ? 'Drag to reorder · arrow keys to move · Esc to cancel' : 'Drag to resize · arrow keys to adjust size · Esc to cancel'} disabled={busy} onPointerDown={event => start(event, widget, mode)} onKeyDown={event => keyboard(event, widget, mode)}>{mode === 'move' ? <GripVertical size={14} /> : <MoveDiagonal2 size={14} />}</IconButton>
  }
  const items = preview?.items ?? widgets
  return <><span className="sr-only" role="status" aria-live="polite">{announcement}</span><div ref={grid} onPointerMove={event => updateGesture(event.clientX, event.clientY)} onPointerUp={finish} onPointerCancel={cancel} onLostPointerCapture={() => { if (gesture.current) cancel() }} className="dashboard-grid" data-arranging={preview ? true : undefined} aria-label={`${name} widgets`} aria-busy={busy}>{items.map((widget, index) => <article className="dashboard-grid-item" key={widget.id} data-widget-id={widget.id} data-kind={widget.component.kind} data-layout-preview={preview?.id === widget.id || undefined} onPointerEnter={() => { if (!gesture.current) onFocus(widget) }} onFocus={() => onFocus(widget)} style={{ gridColumn: `${widget.layout.column + 1} / span ${widget.layout.width}`, gridRow: `${widget.layout.row + 1} / span ${widget.layout.height}`, '--panel-rows': widget.layout.height } as CSSProperties} data-layout={`${widget.layout.column},${widget.layout.row},${widget.layout.width},${widget.layout.height}`}>
    {children(widget, index, canEdit ? handle(widget, 'move') : null)}
    {canEdit ? handle(widget, 'resize') : null}
    {preview?.id === widget.id ? <span className="dashboard-layout-size">{widget.layout.width}/12 wide · {widget.layout.height} rows</span> : null}
  </article>)}</div></>
}
