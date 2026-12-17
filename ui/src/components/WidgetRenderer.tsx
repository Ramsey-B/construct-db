import { useInfiniteQuery, useMutation } from '@tanstack/react-query'
import { useReactTable, getCoreRowModel, flexRender, type ColumnDef } from '@tanstack/react-table'
import { ArrowDown, ArrowUp, Columns3, Filter, X, LoaderCircle, Plus, Check } from 'lucide-react'
import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { continueRecordPage, startTablePage, closeTablePage, tableFieldPage, type InChatWidget, type RecordPage } from '../lib/api'
import { tableFields, tableSource, tableQueryJSON, type TableFilter, type TableSort } from '../lib/table-query'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import type { WidgetChartOption } from '../lib/widget-chart-runtime'
import { Button, IconButton } from './Button'
import { Input, Select } from './FormControls'
import { WidgetFrame } from './States'
import { PinWidgetControl } from './PinWidgetControl'

function numeric(value: unknown) {
  const parsed = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function label(value: unknown) {
  if (value === null) return 'null'
  if (typeof value === 'string') return value
  if (typeof value === 'object') return recordJSON(value)
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') return `${value}`
  return ''
}

export function widgetChartOption(widget: InChatWidget): WidgetChartOption {
  const { kind, encoding, options = {} } = widget.component
  const rows = [...widget.data.rows]
  const x = encoding.x ?? ''
  const y = encoding.y ?? encoding.value ?? ''
  if ((kind === 'line' || kind === 'area') && x) {
    rows.sort((left, right) => label(left[x]).localeCompare(label(right[x]), undefined, { numeric: true }))
  }
  const base = {
    animation: false,
    color: ['#73b5fa', '#ffb357', '#73bf69', '#b877d9', '#f2495c'],
    textStyle: { color: '#aeb9c7', fontFamily: 'Inter, ui-sans-serif, system-ui', fontSize: 10 },
    tooltip: { trigger: kind === 'pie' || kind === 'gauge' ? 'item' : 'axis', backgroundColor: '#111821', borderColor: '#273240', textStyle: { color: '#ecf1f7' } },
  }
  if (kind === 'pie') {
    return { ...base, series: [{ type: 'pie', radius: [`${Math.round((options.inner_radius ?? 0) * 100)}%`, '72%'], data: rows.map((row) => ({ name: label(row[x]), value: numeric(row[encoding.value ?? y]) })) }] }
  }
  if (kind === 'gauge') {
    return { ...base, series: [{ type: 'gauge', min: options.min ?? 0, max: options.max ?? 100, startAngle: 180, endAngle: 0, center: ['50%', '68%'], radius: '90%', splitNumber: 2, pointer: { show: false }, progress: { show: true, width: 12, roundCap: true }, axisLine: { roundCap: true, lineStyle: { width: 12, color: [[1, '#30363e']] } }, axisTick: { show: false }, splitLine: { show: false }, axisLabel: { color: '#9ca6b4', distance: 15, fontSize: 10 }, detail: { color: '#ecf1f7', fontSize: 28, offsetCenter: [0, '-15%'] }, data: [{ value: numeric(rows[0]?.[encoding.value ?? y]) }] }] }
  }
  if (kind === 'heatmap') {
    const xValues = [...new Set(rows.map((row) => label(row[x])))]
    const yKey = encoding.y ?? ''
    const yValues = [...new Set(rows.map((row) => label(row[yKey])))]
    return { ...base, grid: { left: 44, right: 18, top: 16, bottom: 48 }, xAxis: { type: 'category', data: xValues }, yAxis: { type: 'category', data: yValues }, series: [{ type: 'heatmap', data: rows.map((row) => [xValues.indexOf(label(row[x])), yValues.indexOf(label(row[yKey])), numeric(row[encoding.value ?? ''])]) }] }
  }
  const seriesType = kind === 'scatter' ? 'scatter' : kind === 'bar' ? 'bar' : 'line'
  return {
    ...base,
    grid: { left: 48, right: 18, top: 18, bottom: 48, containLabel: true },
    xAxis: { type: kind === 'scatter' ? 'value' : 'category', data: kind === 'scatter' ? undefined : rows.map((row) => label(row[x])), axisLabel: { hideOverlap: true, color: '#9ca6b4' }, axisLine: { lineStyle: { color: '#41464f' } }, axisTick: { show: false } },
    yAxis: { type: 'value', min: options.min, max: options.max, axisLabel: { color: '#9ca6b4' }, splitLine: { lineStyle: { color: '#2b3038' } } },
    series: [{ type: seriesType, areaStyle: kind === 'area' ? { opacity: 0.22 } : undefined, stack: options.stacked ? 'total' : undefined, smooth: kind === 'line' || kind === 'area', data: kind === 'scatter' ? rows.map((row) => [numeric(row[x]), numeric(row[y])]) : rows.map((row) => numeric(row[y])) }],
  }
}

function EChart({ widget }: { widget: InChatWidget }) {
  const host = useRef<HTMLDivElement>(null)
  const option = useMemo(() => widgetChartOption(widget), [widget])
  useEffect(() => {
    if (!host.current) return
    const element = host.current
    let dispose: (() => void) | undefined
    let cancelled = false
    void import('../lib/widget-chart-runtime').then(({ mountWidgetChart }) => {
      if (!cancelled) dispose = mountWidgetChart(element, option)
    })
    return () => {
      cancelled = true
      dispose?.()
    }
  }, [option])
  return <div className="widget-chart" ref={host} role="img" aria-label={`${widget.component.kind} chart: ${widget.title}`} />
}

function Stat({ widget }: { widget: InChatWidget }) {
  const name = widget.component.encoding.value ?? widget.component.encoding.y ?? 'value'
  return <div className="chat-stat"><strong>{label(widget.data.rows[0]?.[name])}</strong><span>{name}</span></div>
}

function Timeline({ widget }: { widget: InChatWidget }) {
  const x = widget.component.encoding.x ?? ''
  const value = widget.component.encoding.value ?? ''
  const rows = [...widget.data.rows].sort((left, right) => label(left[x]).localeCompare(label(right[x])))
  return <ol className="widget-timeline">{rows.map((row, index) => <li key={`${label(row[x])}-${index}`}><time>{label(row[x])}</time><span>{label(row[value])}</span></li>)}</ol>
}

function recordsToRows(page: RecordPage) {
  return page.records.map((record) => ({ id: record.id, raw: record.raw }))
}

class RecordNumber {
  constructor(readonly source: string) {}
}

export function recordJSON(value: unknown): string {
  if (value instanceof RecordNumber) return value.source
  if (Array.isArray(value)) return `[${value.map(recordJSON).join(',')}]`
  if (value && typeof value === 'object') return `{${Object.entries(value).map(([key, child]) => `${JSON.stringify(key)}:${recordJSON(child)}`).join(',')}}`
  return JSON.stringify(value) ?? 'null'
}

// The JSON source context preserves numeric lexemes, including large integers
// and precise decimals. Older engines without source context keep the full raw
// record view rather than displaying rounded field values.
export function recordObject(raw: unknown): Record<string, unknown> | undefined {
  if (typeof raw === 'string') {
    let lossless = true
    try {
      raw = JSON.parse(raw, (_key: string, value: unknown, context?: { source?: string }) => {
        if (typeof value !== 'number') return value
        if (!context?.source) { lossless = false; return value }
        return new RecordNumber(context.source)
      }) as unknown
    } catch { return undefined }
    if (!lossless) return undefined
  }
  return raw && typeof raw === 'object' && !Array.isArray(raw) ? raw as Record<string, unknown> : undefined
}

// Field names are literal JSON keys, including dots, id, raw and __proto__.
// This is only a view over the retained records; it never changes query results.
export function widgetTableColumns(selected: string[], rows: Array<Record<string, unknown>>) {
  const recordView = selected.length === 2 && selected.includes('id') && selected.includes('raw')
  const records = new Map(rows.map((row) => [row, recordObject(row.raw)]))
  const fields = recordView ? [...new Set([...records.values()].flatMap((raw) => raw ? Object.keys(raw) : []))].slice(0, 1000) : []
  const columns: Array<{ id: string; header: string; value: (row: Record<string, unknown>) => unknown }> = []
  if (fields.length) {
    for (const field of fields) columns.push({ id: `field:${field}`, header: field, value: (row) => {
      const raw = records.get(row) ?? recordObject(row.raw)
      const value = raw && Object.hasOwn(raw, field) ? raw[field] : undefined
      return value instanceof RecordNumber ? value.source : value
    } })
    // Keep full records available, including nested fields and fields beyond
    // the display limit, and distinguish storage identity from a user's id.
    columns.push({ id: 'record:id', header: 'Record ID', value: (row) => row.id })
    columns.push({ id: 'record:raw', header: 'Full record', value: (row) => row.raw })
    return columns
  }
  return selected.map((name) => ({ id: name, header: name, value: (row: Record<string, unknown>) => row[name] }))
}

function WidgetTable({ widget }: { widget: InChatWidget }) {
  const { token } = useAuth()
  const source = useMemo(() => tableSource(widget), [widget])
  const [pages, setPages] = useState([{ rows: widget.data.rows, cursor: widget.data.next_cursor ?? '', number: 1 }])
  const [pageIndex, setPageIndex] = useState(0)
  const [sorting, setSorting] = useState<TableSort>()
  const [filters, setFilters] = useState<TableFilter[]>([])
  const [drafts, setDrafts] = useState<TableFilter[]>([])
  const [filterOpen, setFilterOpen] = useState(false)
  const [columnOpen, setColumnOpen] = useState(false)
  const [columnSearch, setColumnSearch] = useState('')
  const [hidden, setHidden] = useState<string[] | undefined>(() => readTableColumns(widget.widget_id))
  const [scrollTop, setScrollTop] = useState(0)
  const [paging, setPaging] = useState(false)
  const [pageError, setPageError] = useState('')
  const viewport = useRef<HTMLDivElement>(null)
  const tableHost = useRef<HTMLDivElement>(null)
  const [viewportHeight, setViewportHeight] = useState(238)
  useEffect(() => {
    const element = viewport.current
    if (!element) return
    const observer = new ResizeObserver(() => setViewportHeight(element.clientHeight))
    observer.observe(element)
    return () => observer.disconnect()
  }, [])
  useEffect(() => {
    if (!filterOpen && !columnOpen) return
    const close = () => { setFilterOpen(false); setColumnOpen(false) }
    const pointer = (event: PointerEvent) => {
      const target = event.target
      if (!(target instanceof Node)) return
      const keep = [...(tableHost.current?.querySelectorAll('.table-controls,.table-column-picker,.table-filter-editor') ?? [])].some(element => element.contains(target))
      if (!keep) close()
    }
    const key = (event: KeyboardEvent) => { if (event.key === 'Escape') close() }
    document.addEventListener('pointerdown', pointer); document.addEventListener('keydown', key)
    return () => { document.removeEventListener('pointerdown', pointer); document.removeEventListener('keydown', key) }
  }, [filterOpen, columnOpen])
  const alive = useRef(true)
  const ownedCursor = useRef('')
  const scope = source?.snapshot?.collection ?? source?.collection ?? widget.data.page_collection ?? ''
  useEffect(() => {
    alive.current = true
    return () => {
      alive.current = false
      if (ownedCursor.current) void closeTablePage(token, scope, ownedCursor.current).catch(() => {})
    }
  }, [token, scope])
  const catalogQuery = useInfiniteQuery({
    queryKey: ['table-fields', token, source?.collection, source?.generation, source?.snapshot?.token],
    initialPageParam: '',
    queryFn: ({ pageParam }) => tableFieldPage(token, source!.collection, source!.generation, pageParam, source!.snapshot),
    getNextPageParam: (last, all) => all.length < 10 ? last.next_path : undefined,
    enabled: Boolean(source), retry: false, gcTime: 0,
  })
  const fields = useMemo(() => tableFields(catalogQuery.data?.pages.flatMap(page => page.fields) ?? []), [catalogQuery.data])
  const pageRequest = useMutation({ gcTime: 0, mutationFn: (input: { cursor: string } | { queryJSON: string }) => 'cursor' in input ? continueRecordPage(token, scope, input.cursor) : startTablePage(token, source!.collection, input.queryJSON, source!.snapshot) })
  const page = pages[pageIndex]!
  const selected = widget.component.table?.columns?.length ? widget.component.table.columns : widget.data.columns.map(column => column.name)
  const definitions = useMemo(() => {
    // Use the bounded initial result plus schema, so empty pages retain headers.
    const base = widgetTableColumns(selected, widget.data.rows)
    const known = new Set(base.map(column => column.id))
    if (source) for (const field of fields) {
      if (known.has(field.column)) continue
      base.push({ id: field.column, header: field.name, value: row => {
        let value: unknown = recordObject(row.raw)
        for (const key of field.path) value = value && typeof value === 'object' && Object.hasOwn(value, key) ? (value as Record<string, unknown>)[key] : undefined
        return value instanceof RecordNumber ? value.source : value
      } })
    }
    return base
  }, [selected, widget.data.rows, source, fields])
  const columns = useMemo<ColumnDef<Record<string, unknown>>[]>(() => definitions.map(column => ({ id: column.id, accessorFn: column.value, header: column.header, cell: info => label(info.getValue()) })), [definitions])
  const hiddenColumns = hidden ?? definitions.filter((column, index) => index >= 12 || column.id === 'record:raw').map(column => column.id)
  const visibility = Object.fromEntries(hiddenColumns.map(id => [id, false]))
  if (definitions.every(column => visibility[column.id] === false) && definitions[0]) visibility[definitions[0].id] = true
  const table = useReactTable({ data: page.rows, columns, state: { columnVisibility: visibility }, manualSorting: true, manualFiltering: true, getCoreRowModel: getCoreRowModel() })
  const renderedRows = table.getRowModel().rows
  const rowHeight = 34
  const start = Math.max(0, Math.floor(Math.max(0, scrollTop - rowHeight) / rowHeight) - 3)
  const end = Math.min(renderedRows.length, start + Math.ceil(viewportHeight / rowHeight) + 6)
  function resetScroll() { setScrollTop(0); viewport.current?.scrollTo({ top: 0 }) }
  function toggleColumn(id: string) {
    const next = hiddenColumns.includes(id) ? hiddenColumns.filter(value => value !== id) : [...hiddenColumns, id]
    if (definitions.every(column => next.includes(column.id))) return
    setHidden(next); writeTableColumns(widget.widget_id, next)
  }
  async function run(nextSort: TableSort | undefined, nextFilters: TableFilter[]) {
    if (!source || paging) return
    setPaging(true); setPageError('')
    try {
      const result = await pageRequest.mutateAsync({ queryJSON: tableQueryJSON(source, nextSort, nextFilters, fields) })
      if (!alive.current) { if (result.next_cursor) void closeTablePage(token, scope, result.next_cursor).catch(() => {}); return }
      if (ownedCursor.current) void closeTablePage(token, scope, ownedCursor.current).catch(() => {})
      ownedCursor.current = result.next_cursor ?? ''
      setPages([{ rows: recordsToRows(result), cursor: result.next_cursor ?? '', number: 1 }]); setPageIndex(0)
      setSorting(nextSort); setFilters(nextFilters); setDrafts(nextFilters); resetScroll()
    } catch (error) { if (alive.current) setPageError(presentError(error).reason) }
    finally { if (alive.current) setPaging(false) }
  }
  async function nextPage() {
    if (paging) return
    if (pageIndex < pages.length - 1) { setPageIndex(pageIndex + 1); resetScroll(); return }
    if (!page.cursor || !scope) return
    setPaging(true); setPageError('')
    try {
      const result = await pageRequest.mutateAsync({ cursor: page.cursor })
      if (!alive.current) return
      const next = [...pages, { rows: recordsToRows(result), cursor: result.next_cursor ?? '', number: page.number + 1 }].slice(-3)
      setPages(next); setPageIndex(next.length - 1); resetScroll()
    } catch (error) { if (alive.current) setPageError(presentError(error).reason) }
    finally { if (alive.current) setPaging(false) }
  }
  function sort(id: string) {
    const next = sorting?.id !== id ? { id, desc: false } : sorting.desc ? undefined : { id, desc: true }
    void run(next, filters)
  }
  const filterFields = fields.filter(field => !filters.some(filter => filter.field === field.id))
  const visibleCount = table.getVisibleLeafColumns().length
  return <div ref={tableHost} className="widget-table-wrap" aria-busy={paging}>
    <div className="widget-table-toolbar">
      <div className="table-controls">
        <Button size="compact" variant="ghost" onClick={() => { setColumnOpen(!columnOpen); setFilterOpen(false) }} aria-expanded={columnOpen}><Columns3 size={14} />Columns</Button>
        {source ? <Button size="compact" variant="ghost" onClick={() => { setFilterOpen(!filterOpen); setColumnOpen(false) }} aria-expanded={filterOpen}><Filter size={14} />Filters{filters.length ? ` (${filters.length})` : ''}</Button> : null}
        {paging ? <LoaderCircle className="busy-mark" size={14} aria-label="Loading table page" /> : null}
      </div>
      <span>Page {page.number} · {page.rows.length} rows{page.cursor ? ' · more available' : ''}</span>
    </div>
    {columnOpen ? <div className="table-column-picker"><Input controlSize="compact" aria-label="Find columns" placeholder="Find columns…" value={columnSearch} onChange={event => setColumnSearch(event.target.value)} /><div>{definitions.filter(column => column.header.toLowerCase().includes(columnSearch.toLowerCase())).map(column => <label key={column.id}><input type="checkbox" checked={!hiddenColumns.includes(column.id)} disabled={visibleCount === 1 && !hiddenColumns.includes(column.id)} onChange={() => toggleColumn(column.id)} />{column.header}</label>)}</div><small>Column choices are saved in this browser.</small>{catalogQuery.hasNextPage ? <Button size="compact" variant="ghost" disabled={catalogQuery.isFetching} onClick={() => void catalogQuery.fetchNextPage()}>Load more columns</Button> : null}</div> : null}
    {filterOpen && source ? <form className="table-filter-editor" onSubmit={event => { event.preventDefault(); void run(sorting, drafts) }}>
      <span>Match all filters across the query result</span>
      {drafts.map((filter, index) => {
        const field = fields.find(field => field.id === filter.field)
        const operators = field?.type === 'string' ? ['eq', 'ne', 'contains', 'prefix', ...(field.format ? ['gt', 'lt'] : []), 'null', 'missing', 'not_null'] : field?.type === 'integer' ? ['eq', 'ne', 'gt', 'lt', 'null', 'missing', 'not_null'] : ['eq', 'ne', 'null', 'missing', 'not_null']
        const update = (value: Partial<TableFilter>) => setDrafts(drafts.map((item, i) => i === index ? { ...item, ...value } : item))
        return <div className="table-filter-row" key={index}><Select controlSize="compact" aria-label={`Filter column ${index + 1}`} value={filter.field} onChange={event => update({ field: event.target.value, op: 'eq', value: '' })}>{fields.map(field => <option value={field.id} key={field.id}>{field.name}</option>)}</Select><Select controlSize="compact" aria-label={`Filter operator ${index + 1}`} value={filter.op} onChange={event => update({ op: event.target.value })}>{operators.map(op => <option key={op} value={op}>{{ eq: 'equals', ne: 'does not equal', contains: 'contains', prefix: 'starts with', gt: 'greater than', lt: 'less than', null: 'is null', missing: 'is missing', not_null: 'has a value' }[op]}</option>)}</Select>{!['null', 'missing', 'not_null'].includes(filter.op) ? field?.type === 'boolean' ? <Select controlSize="compact" aria-label={`Filter value ${index + 1}`} value={filter.value} onChange={event => update({ value: event.target.value })}><option value="" disabled>Choose…</option><option>true</option><option>false</option></Select> : <Input controlSize="compact" placeholder="Enter a value…" aria-label={`Filter value ${index + 1}`} value={filter.value} onChange={event => update({ value: event.target.value })} /> : null}<IconButton size="icon-compact" aria-label={`Remove filter ${index + 1}`} onClick={() => setDrafts(drafts.filter((_, i) => i !== index))}><X size={14} /></IconButton></div>
      })}
      <div className="table-filter-actions"><Button size="compact" type="button" variant="secondary" disabled={paging || !fields.length || drafts.length >= 8} onClick={() => setDrafts([...drafts, { field: (filterFields[0] ?? fields[0])!.id, op: 'eq', value: '' }])}><Plus size={14} />Add filter</Button><Button size="compact" type="submit" disabled={paging}><Check size={14} />Apply filters</Button><Button size="compact" type="button" variant="ghost" disabled={paging} onClick={() => void run(sorting, [])}>Clear filters</Button></div>
    </form> : null}
    {catalogQuery.error ? <p className="chat-error" role="alert">Column controls unavailable: {presentError(catalogQuery.error).reason} <button onClick={() => void catalogQuery.refetch()}>Retry</button></p> : null}
    <div ref={viewport} className="widget-table-scroll" onScroll={event => setScrollTop(event.currentTarget.scrollTop)}>
      <table><thead>{table.getHeaderGroups().map(group => <tr key={group.id}>{group.headers.map(header => {
        const sortable = source && (header.id === 'record:id' || fields.some(field => field.column === header.id))
        return <th key={header.id} aria-sort={sorting?.id === header.id ? sorting.desc ? 'descending' : 'ascending' : 'none'}><button disabled={!sortable || paging} title={sortable ? 'Sort all matching records on the server' : 'Sorting is available for supported scalar record fields'} onClick={() => sort(header.id)}>{flexRender(header.column.columnDef.header, header.getContext())}{sorting?.id === header.id ? sorting.desc ? <ArrowDown size={12} /> : <ArrowUp size={12} /> : null}</button></th>
      })}</tr>)}</thead>
      <tbody><tr aria-hidden="true" className="virtual-pad"><td colSpan={visibleCount} style={{ height: start * rowHeight }} /></tr>{renderedRows.slice(start, end).map(row => <tr key={row.id}>{row.getVisibleCells().map(cell => <td key={cell.id} title={label(cell.getValue())}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>)}</tr>)}<tr aria-hidden="true" className="virtual-pad"><td colSpan={visibleCount} style={{ height: Math.max(0, (renderedRows.length - end) * rowHeight) }} /></tr></tbody></table>
      {!page.rows.length ? <p className="table-empty">No records match these filters.</p> : null}
    </div>
    {pageError ? <p className="chat-error" role="alert">{pageError} {source ? 'Change the controls to retry, or refresh the panel if its snapshot has expired.' : ''}</p> : null}
    <div className="table-pagination">{source ? <Button size="compact" variant="ghost" disabled={paging || page.number === 1} onClick={() => void run(sorting, filters)}>First page</Button> : null}<Button size="compact" variant="ghost" disabled={paging || pageIndex === 0} onClick={() => { setPageIndex(pageIndex - 1); resetScroll() }}>Previous</Button><Button size="compact" variant="ghost" disabled={paging || !page.cursor} onClick={() => void nextPage()}>Next page</Button></div>
  </div>
}

function readTableColumns(id: string): string[] | undefined {
  try { const value: unknown = (JSON.parse(localStorage.getItem('constructdb-table-columns') ?? '{}') as Record<string, unknown>)[id]; return Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string').slice(0, 1000) : undefined } catch { return undefined }
}
function writeTableColumns(id: string, hidden: string[]) {
  try {
    const values = JSON.parse(localStorage.getItem('constructdb-table-columns') ?? '{}') as Record<string, string[]>
    delete values[id]; values[id] = hidden
    localStorage.setItem('constructdb-table-columns', JSON.stringify(Object.fromEntries(Object.entries(values).slice(-100))))
  } catch { /* Private browsing may disable persistence; controls still work. */ }
}

export function WidgetRenderer({ widget, pin, action, onFocus }: { widget: InChatWidget; pin?: { threadID: string }; action?: ReactNode; onFocus?: () => void }) {
  const kind = widget.component.kind
  return <div onPointerEnter={onFocus} onFocusCapture={onFocus}><WidgetFrame title={widget.title} description={`Exact result · ${kind}`} action={action ?? (pin ? <PinWidgetControl threadID={pin.threadID} widget={widget} /> : undefined)}>
    {kind === 'table' ? <WidgetTable key={`${widget.widget_id}:${widget.result_id}`} widget={widget} /> : kind === 'stat' ? <Stat widget={widget} /> : kind === 'timeline' ? <Timeline widget={widget} /> : <EChart widget={widget} />}
    <footer className="widget-provenance"><span title={`Result reference: ${widget.result_id}`}>From ConstructDB</span><span>{widget.data.rows.length} returned row{widget.data.rows.length === 1 ? '' : 's'}</span></footer>
  </WidgetFrame></div>
}
