import { ChevronDown, ChevronRight, Info, MessageSquare } from 'lucide-react'
import { useMutation } from '@tanstack/react-query'
import { searchFields } from '../lib/api'
import { useId, useState } from 'react'
import type { CatalogField, Description } from '../lib/api'
import { buildFieldTree, displayFieldPath, fieldPathSegments, type FieldTreeNode } from '../lib/catalog'
import { InlineNotes } from './InlineNotes'

function ValueVarietyInfo({ approximate, incomplete }: { approximate: boolean; incomplete: boolean }) {
  const id = useId()
  const [open, setOpen] = useState(false)
  return <span className="field-info" onMouseEnter={() => setOpen(true)} onMouseLeave={event => { if (!event.currentTarget.contains(document.activeElement)) setOpen(false) }}>
    <button type="button" aria-label="About value variety" aria-describedby={id} onFocus={() => setOpen(true)} onBlur={() => setOpen(false)} onClick={() => setOpen(true)} onKeyDown={event => { if (event.key === 'Escape') { event.stopPropagation(); setOpen(false) } }}><Info size={13} aria-hidden="true" /></button>
    <span id={id} role="tooltip" hidden={!open}>Value variety compares distinct values with occurrences: repeated values score lower; mostly unique values score higher.{approximate ? ' Based on an estimate.' : ''}{incomplete ? ' Profiling is incomplete, so no variety score is shown.' : ''}</span>
  </span>
}

function ShapeBranch({ node, selected, select, notes }: { node: FieldTreeNode; selected: string; select: (id: string) => void; notes: Description[] }) {
  const [open, setOpen] = useState(true)
  const field = node.field
  const name = /\[\*?\]$/.test(field.path) ? '[item]' : fieldPathSegments(field.path)?.at(-1)?.name ?? displayFieldPath(field.path)
  const types = Object.keys(field.types).join(' | ') || 'unknown'
  if (field.path === '$') return <>{node.children.map(child => <ShapeBranch key={child.field.field_id} node={child} selected={selected} select={select} notes={notes} />)}</>
  return <div className="shape-branch"><div className="shape-line" data-selected={selected === field.field_id || undefined}>
    {node.children.length ? <button className="shape-toggle" aria-label={`${open ? 'Collapse' : 'Expand'} ${name}`} onClick={() => setOpen(!open)}>{open ? <ChevronDown size={12} /> : <ChevronRight size={12} />}</button> : <span className="shape-indent" />}
    <button className="shape-field" aria-label={`${name}: ${types}`} onClick={() => select(field.field_id)} aria-pressed={selected === field.field_id}><span>{name}</span><span className="shape-type">: {types}</span>{notes.some(note => note.scope.field === field.field_id) ? <MessageSquare size={11} aria-label="Has notes" /> : null}</button>
    {node.children.length ? <span>{open ? ' {' : ' { … }'}</span> : <span>,</span>}
  </div>{open && node.children.length ? <><div className="shape-children">{node.children.map(child => <ShapeBranch key={child.field.field_id} node={child} selected={selected} select={select} notes={notes} />)}</div><div className="shape-close">{'},'}</div></> : null}</div>
}

export function fieldUniqueness(field: CatalogField) {
  const population = field.cardinality.eligible_occurrences ?? field.occurrences
  if (field.cardinality.coverage !== 'complete' || population <= 0) return undefined
  return Math.round(Math.min(100, Math.max(0, field.distinct_estimate / population * 100)))
}

export function FieldExplorer({ fields, descriptions, recordsProfiled, token, collection, nextPath, generation }: { nextPath?: string | undefined; generation: number; fields: CatalogField[]; descriptions: Description[]; recordsProfiled: number; token: string; collection: string }) {
  const [selected, setSelected] = useState('')
  const [filter, setFilter] = useState('')
  const [extra, setExtra] = useState<CatalogField[]>([])
  const [cursor, setCursor] = useState(nextPath)
  const more = useMutation({ mutationFn: () => searchFields(token, collection, generation, cursor), onSuccess: page => { setExtra(current => [...current, ...page.fields]); setCursor(page.next_path) } })
  const allFields = [...fields, ...extra]
  const field = allFields.find(item => item.field_id === selected)
  const tree = buildFieldTree(filter ? allFields.filter(item => displayFieldPath(item.path).toLowerCase().includes(filter.toLowerCase())) : allFields)
  const uniqueness = field ? fieldUniqueness(field) : undefined
  return <div className="field-explorer">
    <input className="field-search" aria-label="Find a field" placeholder="Find a field…" value={filter} onChange={event => setFilter(event.target.value)} />
    <div className="object-shape" aria-label="Collection object shape"><div>{'{'}</div>{tree.map(node => <ShapeBranch key={node.field.field_id} node={node} selected={selected} select={setSelected} notes={descriptions} />)}<div>{'}'}</div></div>
    {cursor ? <button className="text-action" disabled={more.isPending} onClick={() => more.mutate()}>{more.isPending ? 'Loading fields…' : `Load more fields (${allFields.length} loaded)`}</button> : null}
    {more.error ? <p role="alert">{more.error.message}</p> : null}
    {field ? <section className="selected-field" aria-label="Selected field details"><h3>{displayFieldPath(field.path)}</h3><dl className="property-rows">
      <div><dt>Type</dt><dd>{Object.keys(field.types).join(' or ')}</dd></div>
      <div><dt>Present in documents</dt><dd>{recordsProfiled ? `${Math.round(field.documents / recordsProfiled * 100)}%` : 'Not measured'} <small>({field.documents.toLocaleString()} of {recordsProfiled.toLocaleString()})</small></dd></div>
      <div><dt>Distinct values</dt><dd>{field.cardinality.coverage === 'not_applicable' ? 'Not applicable' : field.cardinality.coverage === 'uninspected' ? 'Not measured' : `${field.distinct_approximate ? '≈ ' : ''}${Math.round(field.distinct_estimate).toLocaleString()}`}</dd></div>
      <div><dt className="field-stat-label">Value variety<ValueVarietyInfo key={field.field_id} approximate={field.distinct_approximate} incomplete={field.cardinality.coverage !== 'complete'} /></dt><dd>{uniqueness === undefined ? 'Not enough data' : `${uniqueness >= 75 ? 'High' : uniqueness >= 25 ? 'Medium' : 'Low'} · ${uniqueness}/100`}</dd></div>
      {Object.keys(field.formats ?? {}).length ? <div><dt>Recognized formats</dt><dd>{Object.keys(field.formats ?? {}).join(', ').replaceAll('_', ' ')}</dd></div> : null}
    </dl>
    <InlineNotes key={field.field_id} token={token} collection={collection} field={field.field_id} notes={descriptions.filter(note => note.scope.field === field.field_id)} title="Field notes" />
    </section> : <p className="field-explanation">Select a field to see its type, frequency, value variety and notes.</p>}
  </div>
}
