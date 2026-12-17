import { Check, Pencil, Plus, Trash2, X } from 'lucide-react'
import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { searchFields, transitionRelationship, type CatalogField, type CollectionSummary, type CollectionTags, type Description, type Relationship, type SchemaState } from '../lib/api'
import { displayFieldPath, relationshipClass, relationshipStateLabel, type EdgeFilter } from '../lib/catalog'
import { Button } from './Button'
import { FieldExplorer } from './FieldExplorer'
import { InlineNotes } from './InlineNotes'
import { CollectionIconPicker, collectionIconComponent } from './CollectionIconPicker'
import { CollectionTagsEditor, RelationshipEditor } from './MeaningEditor'
import { ConfirmCard } from './ConfirmCard'
import { EmptyState, ErrorState, LoadingState } from './States'

type Props = {
  icon?: string | undefined
  collection: CollectionSummary | undefined
  token: string
  tags: CollectionTags | undefined
  peerCollections: CollectionSummary[]
  requestedCollection: string | undefined
  schema: SchemaState | undefined
  fieldsNextPath?: string | undefined
  fields: CatalogField[] | undefined
  descriptions: Description[] | undefined
  relationships: Relationship[]
  edgeFilter: EdgeFilter
  selectedRelationshipID?: string | undefined
  loading: boolean
  error: unknown
  onClose: () => void
  onRetry: () => void
  onSelectRelationship: (relationship: Relationship) => void
}


export function CatalogDetails({ collection, token, tags, peerCollections, requestedCollection, schema, fields: suppliedFields, fieldsNextPath, descriptions: suppliedDescriptions, relationships, edgeFilter, selectedRelationshipID, loading, error, onClose, onRetry, onSelectRelationship, icon }: Props) {
  const Icon = collectionIconComponent(icon)
  const client = useQueryClient()
  const [tab, setTab] = useState(selectedRelationshipID ? 'relationships' : 'overview')
  const [iconOpen, setIconOpen] = useState(false)
  const [editing, setEditing] = useState<Relationship | 'new'>()
  const [transition, setTransition] = useState<{ relationship: Relationship; action: 'approve' | 'revoke' }>()
  const fields = suppliedFields ?? []
  const descriptions = (suppliedDescriptions ?? []).filter(note => !note.deleted)
  const activeRelationships = relationships.filter(item => item.state !== 'revoked')
  const endpoints = [...new Map(activeRelationships.flatMap(item => [item.definition.left, item.definition.right]).map(endpoint => [`${endpoint.collection}:${endpoint.generation}`, endpoint])).values()]
  const fieldNames = useQuery({
    queryKey: ['relationship-field-names', token, endpoints, activeRelationships.map(item => item.definition.pairs)],
    enabled: tab === 'relationships' && endpoints.length > 0,
    staleTime: 120_000, retry: false,
    queryFn: async () => {
      const result: Record<string, string> = {}
      for (const endpoint of endpoints) {
        const needed = new Set(activeRelationships.flatMap(item => item.definition.pairs.flatMap(pair => [item.definition.left.collection === endpoint.collection ? pair.left : undefined, item.definition.right.collection === endpoint.collection ? pair.right : undefined])).filter(Boolean))
        let after = ''
        for (let page = 0; page < 20; page++) {
          const found = await searchFields(token, endpoint.collection, endpoint.generation, after)
          for (const field of found.fields) { result[`${endpoint.collection}:${field.field_id}`] = displayFieldPath(field.path); needed.delete(field.field_id) }
          if (!needed.size || !found.next_path) break
          after = found.next_path
        }
      }
      return result
    },
  })
  function refreshRelationships(updated: Relationship) {
    client.setQueryData(['collection-details', token, requestedCollection], (current: { relationshipMutations: Relationship[] } | undefined) => current ? { ...current, relationshipMutations: [...current.relationshipMutations.filter(item => item.id !== updated.id), updated] } : current)
    void client.invalidateQueries({ queryKey: ['relationship-graph', token] })
    setEditing(undefined); setTransition(undefined)
  }
  const change = useMutation({ mutationFn: (input: NonNullable<typeof transition>) => transitionRelationship(token, input.relationship.id, input.action, input.relationship.revision), onSuccess: refreshRelationships })
  function fieldName(name: string, id?: string) {
    if (!id) return 'Calculated value'
    const known = name === requestedCollection ? fields.find(field => field.field_id === id) : undefined
    return known ? displayFieldPath(known.path) : fieldNames.data?.[`${name}:${id}`] ?? (id.startsWith('$') ? displayFieldPath(id) : fieldNames.isFetching ? 'Loading field…' : 'Field unavailable')
  }
  if (!requestedCollection) return <EmptyState title="Select a collection" description="Explore its fields, notes and relationships." />
  if (loading) return <LoadingState label={`Loading ${requestedCollection} details`} rows={5} />
  if (error) return <ErrorState title="Collection details unavailable" reason={error instanceof Error ? error.message : 'Could not load this collection.'} onRetry={onRetry} />
  if (!collection) return <EmptyState title="Collection not published" description="This collection has no published schema." />
  return <div className="details-content">
    <header><div><button className="collection-icon-trigger" aria-label="Change collection icon" onClick={() => setIconOpen(!iconOpen)}><Icon size={22} /></button><h2>{collection.collection}</h2></div><Button variant="ghost" size="icon" aria-label="Close collection details" onClick={onClose}><X size={18} /></Button></header>
    {iconOpen ? <CollectionIconPicker token={token} collection={collection.collection} /> : null}
    <div className="inspector-tabs" role="tablist" aria-label="Collection inspector">{(['overview', 'fields', 'relationships'] as const).map((name, index, tabs) => <button key={name} id={`inspector-tab-${name}`} role="tab" aria-selected={tab === name} aria-controls={`inspector-${name}`} tabIndex={tab === name ? 0 : -1} onClick={() => setTab(name)} onKeyDown={event => { const next = event.key === 'ArrowRight' ? tabs[(index + 1) % tabs.length] : event.key === 'ArrowLeft' ? tabs[(index + tabs.length - 1) % tabs.length] : event.key === 'Home' ? tabs[0] : event.key === 'End' ? tabs[tabs.length - 1] : undefined; if (next) { event.preventDefault(); setTab(next); document.getElementById(`inspector-tab-${next}`)?.focus() } }}>{name[0]!.toUpperCase() + name.slice(1)}{name === 'relationships' ? <span>{activeRelationships.length}</span> : null}</button>)}</div>
    <div role="tabpanel" id="inspector-overview" aria-labelledby="inspector-tab-overview" hidden={tab !== 'overview'}>
      <dl className="property-rows"><div><dt>Status</dt><dd>{schema?.state ?? 'Not profiled'}</dd></div><div><dt>Documents profiled</dt><dd>{(schema?.records_profiled ?? 0).toLocaleString()} / {(schema?.records_seen ?? 0).toLocaleString()}</dd></div><div><dt>Fields loaded</dt><dd>{fields.length}</dd></div></dl>
      {tags ? <CollectionTagsEditor key={tags.revision} token={token} collection={collection.collection} tags={tags} suggestions={[...new Set(peerCollections.flatMap(item => item.tags ?? []))]} /> : null}
      <InlineNotes token={token} collection={collection.collection} notes={descriptions.filter(note => !note.scope.field && !note.scope.relationship)} title="Collection notes" />
    </div>
    <section role="tabpanel" id="inspector-fields" aria-labelledby="inspector-tab-fields" hidden={tab !== 'fields'}><FieldExplorer key={`${collection.collection}:${schema?.generation ?? collection.generation}`} token={token} collection={collection.collection} fields={fields} nextPath={fieldsNextPath} generation={schema?.generation ?? collection.generation} descriptions={descriptions} recordsProfiled={schema?.records_profiled ?? 0} /></section>
    <section role="tabpanel" id="inspector-relationships" aria-labelledby="inspector-tab-relationships" hidden={tab !== 'relationships'}>
      <div className="section-heading"><h3>Relationships</h3><Button size="icon" variant="ghost" aria-label="Add relationship" onClick={() => setEditing('new')}><Plus size={15} /></Button></div>
      {fieldNames.isError ? <p role="alert">Field names could not be loaded. <button onClick={() => void fieldNames.refetch()}>Retry</button></p> : null}
      {editing ? <RelationshipEditor key={editing === 'new' ? 'new' : editing.id} token={token} collection={collection} fields={fields} peerCollections={peerCollections} relationship={editing === 'new' ? undefined : editing} onClose={() => setEditing(undefined)} onSaved={refreshRelationships} /> : null}
      {!activeRelationships.length ? <p className="muted">No relationships yet.</p> : null}
      <div className="relationship-list">{activeRelationships.map(relationship => {
        const left = relationship.definition.left.collection, right = relationship.definition.right.collection
        const peer = left === collection.collection ? right : left
        const kind = relationshipClass(relationship.state)
        return <article key={relationship.id} data-selected={selectedRelationshipID === relationship.id || undefined}>
          <header><button className="relationship-select" onClick={() => onSelectRelationship(relationship)}><strong>{peer}</strong><span className={`authority-badge authority-${kind}`}>{relationshipStateLabel(relationship.state)}</span></button><div className="row-actions"><Button variant="ghost" size="icon" aria-label={`Edit relationship to ${peer}`} onClick={() => setEditing(relationship)}><Pencil size={13} /></Button><Button variant="ghost" size="icon" aria-label={`Remove relationship to ${peer}`} onClick={() => setTransition({ relationship, action: 'revoke' })}><Trash2 size={13} /></Button></div></header>
          <div className="relationship-mapping">{relationship.definition.pairs.map((pair, index) => <div key={index}><span><small>{left}</small><code>{fieldName(left, pair.left)}</code></span><span aria-label="matches">↔</span><span><small>{right}</small><code>{fieldName(right, pair.right)}</code></span></div>)}</div>
          <p>{relationship.definition.description || (relationship.inference ? 'Suggested because these fields share values. Shared values alone do not confirm a business relationship.' : 'These fields are declared to contain matching values.')}</p>
          {relationship.inference ? <p className="muted">Match strength: {Math.round(relationship.inference.score * 100)}/100 · {kind === 'confirmed' ? 'Structurally verified' : 'Needs review'}</p> : null}
          {edgeFilter !== 'all' && kind !== edgeFilter ? <button className="text-action" onClick={() => onSelectRelationship(relationship)}>Show connection on graph</button> : null}
          {relationship.state === 'draft' ? <Button variant="secondary" onClick={() => setTransition({ relationship, action: 'approve' })}><Check size={13} />Approve</Button> : null}
          <InlineNotes token={token} collection={collection.collection} relationship={relationship.id} collections={[...new Set([left, right])]} notes={descriptions.filter(note => note.scope.relationship === relationship.id)} title="Relationship notes" />
        </article>
      })}</div>
      {change.error ? <p role="alert">{change.error.message}</p> : null}
      {transition ? <ConfirmCard title={transition.action === 'approve' ? 'Approve relationship?' : 'Remove relationship?'} description={transition.action === 'approve' ? 'Make this declared connection available for queries.' : 'Remove this connection from the graph. Its history is retained.'} confirmLabel={transition.action === 'approve' ? 'Approve' : 'Remove relationship'} danger={transition.action === 'revoke'} busy={change.isPending} onConfirm={() => change.mutate(transition)} onCancel={() => setTransition(undefined)} /> : null}
    </section>
  </div>
}
