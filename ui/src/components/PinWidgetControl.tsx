import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import { Check, Pin, Plus, X } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { createDashboard, listDashboards, pinDashboardWidget, type InChatWidget } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import { Button, IconButton } from './Button'
import { Input, Select } from './FormControls'
import { ErrorState } from './States'

export function PinWidgetControl({ threadID, widget }: { threadID: string; widget: InChatWidget }) {
  const { token } = useAuth()
  const queryClient = useQueryClient()
  const navigate = useNavigate()
  const [destination, setDestination] = useState('')
  const [newName, setNewName] = useState('')
  const [open, setOpen] = useState(false)
  const [pinned, setPinned] = useState('')
  const dashboards = useQuery({ queryKey: ['dashboards', token], queryFn: () => listDashboards(token), enabled: open && token.length > 0, retry: false })
  const pin = useMutation({
    mutationFn: async (input: { dashboardID?: string; newName?: string; hint: 'kpi' | 'half' | 'full'; policy: 'current' | 'retained_snapshot' }) => {
      let dashboardID = input.dashboardID
      if (!dashboardID && input.newName) {
        dashboardID = (await createDashboard(token, input.newName)).id
        setDestination(dashboardID)
        await queryClient.invalidateQueries({ queryKey: ['dashboards', token] })
      }
      if (!dashboardID) throw new Error('Choose or create a dashboard')
      await pinDashboardWidget(token, dashboardID, { thread_id: threadID, widget_id: widget.widget_id, layout_hint: input.hint, refresh_policy: input.policy })
      return dashboardID
    },
    onSuccess: async (dashboardID) => {
      setPinned(dashboardID)
      setOpen(false)
      await Promise.all([queryClient.invalidateQueries({ queryKey: ['dashboards', token] }), queryClient.invalidateQueries({ queryKey: ['dashboard', token, dashboardID] })])
      await navigate({ to: '/dashboards/$dashboardId', params: { dashboardId: dashboardID }, search: { chat: threadID } })
    },
  })
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const data = new FormData(event.currentTarget)
    const value = (name: string) => { const item = data.get(name); return typeof item === 'string' ? item : '' }
    pin.mutate({
      ...(destination === '__new__' ? { newName: newName.trim() } : { dashboardID: destination }),
      hint: (value('hint') || 'half') as 'kpi' | 'half' | 'full',
      policy: (value('policy') || 'current') as 'current' | 'retained_snapshot',
    })
  }
  const pinError = pin.error ? presentError(pin.error) : undefined
  return <div className="pin-control">
    <Button variant="ghost" size="icon" aria-label={`Pin ${widget.title}`} title={pinned ? 'Pinned copy created' : 'Pin to dashboard'} onClick={() => setOpen((value) => !value)}>{pinned ? <Check size={16} /> : <Pin size={16} />}</Button>
    {open ? <form className="pin-popover" onSubmit={submit}>
      <header><strong>Pin to dashboard</strong><IconButton size="icon-compact" aria-label="Close pin menu" onClick={() => setOpen(false)}><X size={14} /></IconButton></header>
      <label>Dashboard<Select name="dashboard" required value={destination} disabled={dashboards.isPending || Boolean(dashboards.error) || pin.isPending} onChange={(event) => setDestination(event.target.value)}><option value="" disabled>{dashboards.isPending ? 'Loading dashboards…' : 'Choose a dashboard…'}</option>{dashboards.data?.dashboards.filter((dashboard) => dashboard.can_edit !== false).map((dashboard) => <option value={dashboard.id} key={dashboard.id}>{dashboard.name}</option>)}<option value="__new__">+ Create a new dashboard</option></Select></label>
      {destination === '__new__' ? <label>New dashboard name<Input name="new_name" required maxLength={200} value={newName} disabled={pin.isPending} onChange={(event) => setNewName(event.target.value)} placeholder="Operations overview" /></label> : null}
      {dashboards.error ? <><ErrorState title="Dashboards unavailable" reason={presentError(dashboards.error).reason} /><Button type="button" variant="ghost" onClick={() => void dashboards.refetch()}>Try again</Button></> : null}
      <div className="pin-row"><label>Size<Select name="hint" defaultValue={widget.component.kind === 'stat' || widget.component.kind === 'gauge' ? 'kpi' : widget.component.kind === 'line' || widget.component.kind === 'table' ? 'full' : 'half'}><option value="kpi">KPI</option><option value="half">Half</option><option value="full">Full</option></Select></label><label>Refresh<Select name="policy" defaultValue="current"><option value="current">Current data</option><option value="retained_snapshot">Retained snapshot</option></Select></label></div>
      {pinError ? <ErrorState title={pinError.title} reason={pinError.reason} /> : null}
      <Button disabled={pin.isPending || dashboards.isPending || Boolean(dashboards.error) || !destination || (destination === '__new__' && !newName.trim())} aria-busy={pin.isPending}><Plus size={14} />Pin widget</Button>
    </form> : null}
  </div>
}
