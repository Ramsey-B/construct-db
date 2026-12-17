import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Pencil, Plus, Trash2, X } from 'lucide-react'
import { useState } from 'react'
import { deleteDescription, putDescription, type Description } from '../lib/api'
import { Button } from './Button'
import { ConfirmCard } from './ConfirmCard'

export function InlineNotes({ token, collection, notes, field = '', relationship = '', collections, title = 'Notes' }: { token: string; collection: string; notes: Description[]; field?: string; relationship?: string; collections?: string[]; title?: string }) {
  const client = useQueryClient()
  const [editing, setEditing] = useState<Description | 'new'>()
  const [deleting, setDeleting] = useState<Description>()
  const refresh = () => client.invalidateQueries({ queryKey: ['collection-details', token] })
  const save = useMutation({ mutationFn: (text: string) => putDescription(token, editing && editing !== 'new' ? editing.id : `note_${crypto.randomUUID()}`, editing && editing !== 'new' ? editing.revision : 0, collection, text, field, relationship, collections), onSuccess: async () => { setEditing(undefined); await refresh() } })
  const remove = useMutation({ mutationFn: (note: Description) => deleteDescription(token, note.id, note.revision), onSuccess: async () => { setDeleting(undefined); await refresh() } })
  return <section className="inline-notes">
    <header><h3>{title}</h3><Button variant="ghost" size="icon" aria-label={`Add ${title.toLowerCase()}`} onClick={() => { save.reset(); setEditing('new') }}><Plus size={15} /></Button></header>
    {notes.length === 0 && !editing ? <p className="muted">No notes yet.</p> : null}
    {notes.map(note => <article key={note.id}><p>{note.text}</p><footer><small>{note.generated ? 'AI suggestion' : note.actor}</small><Button size="icon" variant="ghost" aria-label={`Edit note ${note.id}`} onClick={() => { save.reset(); setEditing(note) }}><Pencil size={13} /></Button><Button size="icon" variant="ghost" aria-label={`Delete note ${note.id}`} onClick={() => setDeleting(note)}><Trash2 size={13} /></Button></footer></article>)}
    {editing ? <form className="editor-form" key={editing === 'new' ? 'new' : editing.id} onSubmit={event => { event.preventDefault(); save.mutate((new FormData(event.currentTarget).get('text') as string).trim()) }}><label>Note<textarea aria-label="Note" autoFocus name="text" required maxLength={8192} rows={3} defaultValue={editing === 'new' ? '' : editing.text} /></label><div className="editor-actions"><Button disabled={save.isPending}>Save note</Button><Button type="button" variant="ghost" onClick={() => setEditing(undefined)}><X size={13} />Cancel</Button></div></form> : null}
    {save.error || remove.error ? <p role="alert">{(save.error ?? remove.error)?.message} <button onClick={() => void refresh()}>Reload latest</button></p> : null}
    {deleting ? <ConfirmCard title="Delete note?" description="This note will be removed from the context shown here." confirmLabel="Delete note" danger busy={remove.isPending} onConfirm={() => remove.mutate(deleting)} onCancel={() => setDeleting(undefined)} /> : null}
  </section>
}
