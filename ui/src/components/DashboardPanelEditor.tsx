import * as Dialog from '@radix-ui/react-dialog'
import { useMutation, useQuery } from '@tanstack/react-query'
import { AlignLeft, AreaChart, BarChart3, CircleDot, Gauge, Hash, LineChart, LoaderCircle, Play, ScatterChart, Table2, X } from 'lucide-react'
import { useEffect, useId, useState } from 'react'
import { saveDashboardPanel, searchCollections, type DashboardPanelInput, type DashboardWidget } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import { Button, IconButton } from './Button'
import { Input, Select, Textarea } from './FormControls'
import { WidgetRenderer } from './WidgetRenderer'
import { PanelQueryDetails } from './PanelQueryDetails'

const panelKinds = [
  { kind: 'stat', label: 'Metric', icon: Hash, hint: 'One number that matters' },
  { kind: 'table', label: 'Table', icon: Table2, hint: 'Browse records or grouped results' },
  { kind: 'bar', label: 'Bar chart', icon: BarChart3, hint: 'Compare categories' },
  { kind: 'line', label: 'Line chart', icon: LineChart, hint: 'Track a measure over time' },
  { kind: 'area', label: 'Area chart', icon: AreaChart, hint: 'See trends and volume' },
  { kind: 'pie', label: 'Pie chart', icon: CircleDot, hint: 'See a category breakdown' },
  { kind: 'gauge', label: 'Gauge', icon: Gauge, hint: 'Measure against a range' },
  { kind: 'scatter', label: 'Scatter plot', icon: ScatterChart, hint: 'Compare two numeric measures' },
  { kind: 'heatmap', label: 'Heatmap', icon: Table2, hint: 'Compare two dimensions' },
  { kind: 'timeline', label: 'Timeline', icon: LineChart, hint: 'Follow ordered events' },
  { kind: 'text', label: 'Text', icon: AlignLeft, hint: 'Add headings, notes and context' },
] as const

function inlineText(value: string) {
  return value.split(/(\*\*[^*]+\*\*|`[^`]+`)/g).map((part, index) => part.startsWith('**') && part.endsWith('**') ? <strong key={index}>{part.slice(2, -2)}</strong> : part.startsWith('`') && part.endsWith('`') ? <code key={index}>{part.slice(1, -1)}</code> : part)
}

// Text is rendered as React content, never HTML. Supported formatting is
// deliberately small: headings, bullet lists, bold and inline code.
export function DashboardText({ text }: { text: string }) {
  return <div className="dashboard-text">{text.split(/\n\s*\n/).map((block, index) => {
    const lines = block.split('\n')
    if (lines.every((line) => /^[-*] /.test(line))) return <ul key={index}>{lines.map((line, i) => <li key={i}>{inlineText(line.slice(2))}</li>)}</ul>
    return <div key={index}>{lines.map((line, i) => line.startsWith('# ') ? <h3 key={i}>{inlineText(line.slice(2))}</h3> : line.startsWith('## ') ? <h4 key={i}>{inlineText(line.slice(3))}</h4> : <p key={i}>{inlineText(line)}</p>)}</div>
  })}</div>
}

export function DashboardPanelEditor({ dashboardID, widget, initialKind = 'table', onClose, onSaved }: { dashboardID: string; widget?: DashboardWidget | undefined; initialKind?: DashboardPanelInput['kind'] | undefined; onClose: () => void; onSaved: (widget: DashboardWidget) => Promise<void> }) {
  const { token } = useAuth()
  const kind = widget?.component.kind ?? initialKind
  const collectionListID = useId()
  const scope = widget?.queries[0]?.request.scope
  const firstScope: unknown = Array.isArray(scope) ? scope[0] : undefined
  const collection = firstScope && typeof firstScope === 'object' && 'collection' in firstScope && typeof firstScope.collection === 'string' ? firstScope.collection : '' 
  const [input, setInput] = useState<DashboardPanelInput>(() => ({
    name: widget?.name ?? '', description: widget?.description ?? '', kind, collection,
    question: typeof widget?.queries[0]?.request.question === 'string' ? widget.queries[0].request.question : '',
    text: widget?.component.kind === 'text' ? widget.component.text : '',
    layout_hint: widget?.layout.hint ?? (kind === 'table' ? 'full' : kind === 'stat' ? 'kpi' : 'half'),
    ...(widget ? { expected_revision: widget.revision } : {}),
    ...(widget?.component.kind === 'gauge' ? { min: widget.component.options?.min, max: widget.component.options?.max } : {}),
  }))
  const [collectionSearch, setCollectionSearch] = useState(collection)
  useEffect(() => { const timer = setTimeout(() => setCollectionSearch(input.collection ?? ''), 250); return () => clearTimeout(timer) }, [input.collection])
  const collections = useQuery({ queryKey: ['panel-collections', token, collectionSearch], queryFn: () => searchCollections(token, { text: collectionSearch, limit: 50 }), enabled: Boolean(token) && input.kind !== 'text', retry: false, staleTime: 60_000 })
  const preview = useMutation({ mutationFn: () => saveDashboardPanel(token, dashboardID, input, undefined, true) })
  const save = useMutation({ mutationFn: () => saveDashboardPanel(token, dashboardID, input, widget?.id), onSuccess: async (saved) => { await onSaved(saved); onClose() } })
  function update(next: Partial<DashboardPanelInput>) { preview.reset(); save.reset(); setInput((current) => ({ ...current, ...next })) }
  const busy = save.isPending || preview.isPending
  const error = save.error ?? preview.error
  const selected = panelKinds.find((item) => item.kind === input.kind)!
  return <Dialog.Root open onOpenChange={(open) => { if (!open && !busy) onClose() }}><Dialog.Portal>
    <Dialog.Overlay className="dialog-overlay panel-editor-overlay" />
    <Dialog.Content className="panel-editor">
      <header className="panel-editor-heading"><div><Dialog.Title>{widget ? 'Edit panel' : 'Add panel'}</Dialog.Title><Dialog.Description>Turn a question into a visualization, or add context with text.</Dialog.Description></div><IconButton aria-label="Close panel editor" onClick={onClose} disabled={busy}><X size={18} /></IconButton></header>
      <form onSubmit={(event) => { event.preventDefault(); save.mutate() }}>
        <div className="panel-editor-body">
          <aside className="panel-kind-list" aria-label="Visualization type">{panelKinds.map(({ kind: choice, label, icon: Icon }) => <button type="button" key={choice} aria-pressed={input.kind === choice} disabled={busy} onClick={() => update({ kind: choice, collection: choice === 'text' ? '' : input.collection, question: choice === 'text' ? '' : input.question, text: choice === 'text' ? input.text : '', min: undefined, max: undefined, layout_hint: choice === 'table' || choice === 'line' ? 'full' : choice === 'stat' ? 'kpi' : 'half' })}><Icon size={17} />{label}</button>)}</aside>
          <div className="panel-form">
            <div className="panel-type-heading"><selected.icon size={21} /><div><strong>{selected.label}</strong><span>{selected.hint}</span></div></div>
            <label>Panel title<Input aria-label="Panel title" autoFocus required maxLength={200} value={input.name} disabled={busy} onChange={(event) => update({ name: event.target.value })} placeholder={input.kind === 'text' ? 'Team notes' : 'Alerts overview'} /></label>
            {input.kind === 'text' ? <label>Text<Textarea aria-label="Panel text" required rows={8} maxLength={32768} value={input.text} disabled={busy} onChange={(event) => update({ text: event.target.value })} placeholder={'# Weekly overview\nAdd context for your team…'} /><small>Use # headings, - lists, **bold**, and `code`. HTML is displayed as text.</small></label> : <>
              <label>Collection<Input aria-label="Panel collection" list={collectionListID} maxLength={512} value={input.collection ?? ''} disabled={busy} onChange={(event) => update({ collection: event.target.value })} placeholder="All collections · automatic" /><datalist id={collectionListID}>{collections.data?.collections.map((item) => <option key={item.collection} value={item.collection} />)}</datalist><small>Optional. Choose a collection to keep this panel focused on its data.</small></label>
              <label>Data question<Textarea aria-label="Data question" required rows={3} maxLength={32768} value={input.question} disabled={busy} onChange={(event) => update({ question: event.target.value })} placeholder={input.kind === 'table' ? 'Show all alerts' : input.kind === 'stat' || input.kind === 'gauge' ? 'How many alerts are open?' : 'Count alerts grouped by severity'} /><small>Ask for records, a total, or grouped values. Include any filters in your question.</small></label>
              {input.kind === 'gauge' ? <div className="panel-range"><label>Minimum<Input aria-label="Gauge minimum" type="number" step="any" value={input.min ?? ''} disabled={busy} onChange={(event) => update({ min: event.target.value ? Number(event.target.value) : undefined })} placeholder="0" /></label><label>Maximum<Input aria-label="Gauge maximum" type="number" step="any" value={input.max ?? ''} disabled={busy} onChange={(event) => update({ max: event.target.value ? Number(event.target.value) : undefined })} placeholder="100" /></label></div> : null}
              <label>Description<Input aria-label="Panel description" maxLength={1024} value={input.description} disabled={busy} onChange={(event) => update({ description: event.target.value })} placeholder="Optional context for this panel" /></label>
            </>}
            <label>Panel size<Select aria-label="Panel size" value={input.layout_hint} disabled={busy} onChange={(event) => update({ layout_hint: event.target.value as DashboardPanelInput['layout_hint'] })}><option value="kpi">Compact · quarter width</option><option value="half">Standard · half width</option><option value="full">Wide · full width</option></Select></label>
            {input.kind !== 'text' ? <PanelQueryDetails queries={preview.data?.queries ?? (widget?.render ? [widget.render.query] : widget?.queries ?? [])} source={preview.data ? 'Preview' : widget?.render ? 'Latest result' : 'Saved'} /> : null}
          </div>
          <div className="panel-preview"><div className="panel-preview-label">Preview</div>{input.kind === 'text' ? <DashboardText text={input.text || '# Your notes here'} /> : preview.data?.render ? <WidgetRenderer widget={preview.data.render} /> : <div className="panel-preview-empty"><selected.icon size={38} /><strong>{preview.isPending ? 'Querying your data…' : 'See your data here'}</strong><p>Give the panel a title and ask a question, then run it to preview the result.</p></div>}</div>
        </div>
        {error ? <p className="panel-editor-error" role="alert">{presentError(error).reason}</p> : null}
        <footer><span>{input.kind === 'text' ? 'Text is saved with this dashboard.' : 'Data panels query your current data when opened or refreshed.'}</span><Button type="button" variant="ghost" onClick={onClose} disabled={busy}>Cancel</Button>{input.kind !== 'text' ? <Button type="button" variant="secondary" disabled={busy || !input.name.trim() || !input.question.trim()} onClick={() => preview.mutate()}>{preview.isPending ? <LoaderCircle size={15} className="busy-mark" /> : <Play size={15} />}Run query</Button> : null}<Button disabled={busy}>{save.isPending ? <LoaderCircle size={15} className="busy-mark" /> : null}Save panel</Button></footer>
      </form>
    </Dialog.Content>
  </Dialog.Portal></Dialog.Root>
}
