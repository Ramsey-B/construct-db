import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Plus, Trash2, X } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { getCollectionDetails, putCollectionTags, putRelationship, type CatalogField, type CollectionSummary, type CollectionTags, type Relationship, type RelationshipDefinition } from '../lib/api'
import { displayFieldPath } from '../lib/catalog'
import { presentError } from '../lib/errors'
import { Button } from './Button'
import { ConfirmCard } from './ConfirmCard'
import { TagPicker } from './TagPicker'

export function CollectionTagsEditor({ token, collection, tags, suggestions }: { token: string; collection: string; tags: CollectionTags; suggestions: string[] }) {
  const client = useQueryClient()
  const [values, setValues] = useState(tags.tags)
  const [clear, setClear] = useState(false)
  const save = useMutation({ mutationFn: () => putCollectionTags(token, collection, tags.revision, values), onSuccess: async () => { setClear(false); await Promise.all([client.invalidateQueries({ queryKey: ['collection-details', token] }), client.invalidateQueries({ queryKey: ['collections', token] }), client.invalidateQueries({ queryKey: ['collection-exact', token] })]) } })
  return <form className="inline-tag-editor" onSubmit={event => { event.preventDefault(); if (!values.length && tags.tags.length) setClear(true); else save.mutate() }}>
    <label>Tags<TagPicker name="tags" label="Collection tags" options={suggestions} values={values} onChange={setValues} allowCreate placeholder="Add tags…" /></label>
    {JSON.stringify(values) !== JSON.stringify(tags.tags) ? <Button disabled={save.isPending}>Save tags</Button> : null}
    {save.error ? <p role="alert">{presentError(save.error).title}: {presentError(save.error).reason} <button type="button" onClick={() => { save.reset(); void client.invalidateQueries({ queryKey: ['collection-details', token] }) }}>Reload latest</button></p> : null}
    {clear ? <ConfirmCard title="Clear all tags?" description="Remove every tag from this collection." confirmLabel="Clear tags" danger busy={save.isPending} onConfirm={() => save.mutate()} onCancel={() => setClear(false)} /> : null}
  </form>
}

export function RelationshipEditor({ token, collection, fields, peerCollections, relationship, onClose, onSaved }: { token: string; collection: CollectionSummary; fields: CatalogField[]; peerCollections: CollectionSummary[]; relationship?: Relationship | undefined; onClose: () => void; onSaved: (value: Relationship) => void }) {
  const currentIsLeft = !relationship || relationship.definition.left.collection === collection.collection
  const [peerName, setPeerName] = useState(relationship ? (currentIsLeft ? relationship.definition.right.collection : relationship.definition.left.collection) : '')
  const [pairCount, setPairCount] = useState(relationship?.definition.pairs.length ?? 1)
  const peer = peerCollections.find(item => item.collection === peerName)
  const details = useQuery({ queryKey: ['collection-details', token, peerName], queryFn: () => getCollectionDetails(token, peerName), enabled: Boolean(peerName), retry: false })
  const save = useMutation({ mutationFn: (definition: RelationshipDefinition) => putRelationship(token, relationship?.id ?? `relation_${crypto.randomUUID()}`, relationship?.revision ?? 0, definition), onSuccess: onSaved })
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!peer) return
    const form = new FormData(event.currentTarget)
    const pairs = Array.from({ length: pairCount }, (_, i) => {
      const a = form.get(`current_field_${i}`) as string, b = form.get(`peer_field_${i}`) as string
      return { left: currentIsLeft ? a : b, right: currentIsLeft ? b : a, type: form.get(`pair_type_${i}`) as 'string' | 'integer' | 'boolean' }
    })
    const currentEndpoint = { collection: collection.collection, generation: collection.generation }
    const peerEndpoint = { collection: peer.collection, generation: details.data?.schema.generation ?? peer.generation }
    save.mutate({ left: currentIsLeft ? currentEndpoint : peerEndpoint, right: currentIsLeft ? peerEndpoint : currentEndpoint, pairs, description: form.get('description') as string })
  }
  const scalarFields = (items: CatalogField[]) => items.filter(item => Object.keys(item.types).some(type => ['string', 'number', 'boolean'].includes(type)))
  return <form className="editor-form relationship-editor" onSubmit={submit}><header><h3>{relationship ? 'Edit relationship' : 'Add relationship'}</h3><Button type="button" variant="ghost" size="icon" aria-label="Cancel relationship edit" onClick={onClose}><X size={15} /></Button></header>
    <label>Related collection<select aria-label="Related collection" name="relationship_peer" value={peerName} required onChange={event => setPeerName(event.target.value)}><option value="">Choose a collection</option>{peerCollections.filter(item => item.collection !== collection.collection).map(item => <option key={item.collection}>{item.collection}</option>)}</select></label>
    {Array.from({ length: pairCount }, (_, i) => {
      const pair = relationship?.definition.pairs[i]
      return <fieldset className="relationship-pair" key={i}><legend>Connect fields {pairCount > 1 ? i + 1 : ''}</legend><label>{collection.collection}<select name={`current_field_${i}`} required defaultValue={(currentIsLeft ? pair?.left : pair?.right) ?? ''}><option value="">Choose field</option>{scalarFields(fields).map(field => <option key={field.field_id} value={field.field_id}>{displayFieldPath(field.path)}</option>)}</select></label><label>{peerName ? `Field in ${peerName}` : 'Field in related collection'}<select name={`peer_field_${i}`} required defaultValue={(currentIsLeft ? pair?.right : pair?.left) ?? ''}><option value="">Choose field</option>{scalarFields(details.data?.fields?.fields ?? []).map(field => <option key={field.field_id} value={field.field_id}>{displayFieldPath(field.path)}</option>)}</select></label><label>Match type<select name={`pair_type_${i}`} defaultValue={pair?.type ?? 'string'}><option>string</option><option>integer</option><option>boolean</option></select></label></fieldset>
    })}
    <div className="editor-actions"><Button type="button" variant="ghost" disabled={pairCount >= 4} onClick={() => setPairCount(pairCount + 1)}><Plus size={13} />Add field pair</Button><Button type="button" variant="ghost" disabled={pairCount <= 1} onClick={() => setPairCount(pairCount - 1)}><Trash2 size={13} />Remove pair</Button></div>
    <label>Why these fields connect<textarea aria-label="Why these fields connect" name="description" rows={3} defaultValue={relationship?.definition.description ?? ''} maxLength={8192} placeholder="Explain the meaning of this relationship…" /></label>
    <p className="muted">Saved as a draft. Approval is a separate action.</p>
    {save.error || details.error ? <p role="alert">{(save.error ?? details.error)?.message}</p> : null}
    <Button disabled={save.isPending || !peer || details.isPending}>Save draft</Button>
  </form>
}
