import type { QueryClient } from '@tanstack/react-query'
import { getDashboard, type Dashboard } from './api'
import type { DashboardLayout, DashboardWidget } from './api'

export type LayoutChange = { target_index?: number; layout_hint?: DashboardLayout['hint']; width?: number; height?: number; expected_dashboard_revision?: number }
export const panelSize = (hint: DashboardLayout['hint']) => hint === 'kpi' ? { width: 3, height: 1 } : hint === 'full' ? { width: 12, height: 3 } : { width: 6, height: 2 }

/** Preview only. The host validates revisions and computes authoritative placement. */
export function previewDashboardLayout(widgets: DashboardWidget[], id: string, change: LayoutChange): DashboardWidget[] {
  const from = widgets.findIndex(widget => widget.id === id)
  if (from < 0) return widgets
  const result = widgets.map(widget => ({ ...widget, layout: { ...widget.layout } }))
  const item = result.splice(from, 1)[0]!
  if (change.layout_hint) Object.assign(item.layout, panelSize(change.layout_hint), { hint: change.layout_hint })
  if (change.width) item.layout.width = Math.max(3, Math.min(12, change.width))
  if (change.height) item.layout.height = Math.max(1, Math.min(12, change.height))
  result.splice(Math.max(0, Math.min(result.length, change.target_index ?? from)), 0, item)
  const occupied = new Set<string>()
  let startRow = 0, startColumn = 0
  for (const [order, widget] of result.entries()) {
    const { width, height } = widget.layout
    let row = startRow, column = 0
    find: for (;; row++) {
      for (let x = 0; x <= 12 - width; x++) {
        if (row === startRow && x < startColumn) continue
        let free = true
        for (let y = row; y < row + height && free; y++) for (let dx = x; dx < x + width; dx++) if (occupied.has(`${dx}:${y}`)) { free = false; break }
        if (free) { column = x; break find }
      }
    }
    for (let y = row; y < row + height; y++) for (let x = column; x < column + width; x++) occupied.add(`${x}:${y}`)
    Object.assign(widget.layout, { order, row, column })
    startRow = row; startColumn = column
  }
  return result
}

// Layout changes replace definitions while keeping exact, already loaded results.
// Chat and pointer/keyboard edits must not trigger metered data refreshes.
export async function syncDashboardDefinitions(queryClient: QueryClient, token: string, dashboardID: string, saved?: DashboardWidget) {
  const queryKey = ['dashboard', token, dashboardID]
  await queryClient.cancelQueries({ queryKey })
  const next = await getDashboard(token, dashboardID, true)
  queryClient.setQueryData<{ dashboard: Dashboard; widgets: DashboardWidget[] }>(queryKey, current => current && current.dashboard.revision > next.dashboard.revision ? current : ({ ...next, widgets: next.widgets.map(item => {
    const previous = item.id === saved?.id ? saved : current?.widgets.find(old => old.id === item.id)
    return item.component.kind === 'text' ? { ...item, state: 'ready' } : previous ? { ...item, ...(previous.render ? { render: previous.render } : {}), state: previous.state, ...(previous.error ? { error: previous.error } : {}) } : item
  }) }))
  await queryClient.invalidateQueries({ queryKey: ['dashboards', token] })
}
