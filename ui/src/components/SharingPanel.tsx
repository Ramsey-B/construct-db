import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Plus, Share2, X } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { getSession, getSharing, replaceSharing, type AccessRole, type Grant, type Sharing } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import { Button } from './Button'
import { EmptyState, ErrorState, LoadingState } from './States'

export function SharingPanel({ artifactType, artifactID, ownerUserID, accessRole }: { artifactType: Sharing['artifact_type']; artifactID: string; ownerUserID: string; accessRole: AccessRole }) {
  const { token } = useAuth()
  const queryClient = useQueryClient()
  const [open, setOpen] = useState(false)
  const [draft, setDraft] = useState<Grant[] | null>(null)
  const owner = accessRole === 'owner'
  const session = useQuery({ queryKey: ['session', token], queryFn: () => getSession(token), enabled: Boolean(token), retry: false })
  const sharing = useQuery({ queryKey: ['sharing', token, artifactType, artifactID], queryFn: () => getSharing(token, artifactType, artifactID), enabled: open, retry: false })
  const grants = owner ? draft ?? sharing.data?.grants ?? [] : sharing.data?.grants ?? []
  const save = useMutation({
    mutationFn: (grants: Grant[]) => replaceSharing(token, artifactType, artifactID, grants),
    onSuccess: async (updated) => {
      setDraft(updated.grants)
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['sharing', token, artifactType, artifactID] }),
        queryClient.invalidateQueries({ queryKey: artifactType === 'chat' ? ['chat-threads', token] : artifactType === 'skill' ? ['skills', token] : ['dashboards', token] }),
      ])
    },
  })
  function add(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const data = new FormData(event.currentTarget)
    const value = (name: string) => { const item = data.get(name); return typeof item === 'string' ? item : '' }
    const principalType = value('principal_type') as Grant['principal_type']
    const role = value('role') as Grant['role']
    const principalID = principalType === 'tenant' ? session.data?.tenant_id ?? '' : value('principal_id').trim()
    if (!principalID || grants.some((grant) => grant.principal_type === principalType && grant.principal_id === principalID)) return
    setDraft([...grants, { principal_type: principalType, principal_id: principalID, role }])
    event.currentTarget.reset()
  }
  const error = sharing.error ?? save.error
  return <div className="sharing-panel">
    {owner ? <Button variant="secondary" onClick={() => setOpen((value) => !value)} aria-expanded={open}><Share2 size={15} />Share</Button> : <button className="access-badge" onClick={() => setOpen((value) => !value)} aria-expanded={open}><Share2 size={13} />Shared by {ownerUserID} · {accessRole}</button>}
    {open ? <section className="sharing-popover" aria-label={`Share ${artifactType}`}>
      <header><div><strong>Sharing</strong><small>Owner · {ownerUserID}</small></div><Button size="icon" variant="ghost" aria-label="Close sharing" onClick={() => setOpen(false)}><X size={14} /></Button></header>
      <div className="grant-list">{sharing.isPending ? <LoadingState label="Loading sharing access" rows={2} /> : grants.length === 0 ? <EmptyState title={owner ? 'Private' : 'Access unavailable'} description={owner ? `Only you can open this ${artifactType}.` : 'No effective grant was returned.'} /> : grants.map((grant) => <div key={`${grant.principal_type}-${grant.principal_id}`}><span><strong>{grant.principal_id}</strong><small>{grant.principal_type}{grant.inherited ? ' · inherited' : ''}</small></span><select aria-label={`Role for ${grant.principal_id}`} value={grant.role} disabled={!owner || grant.inherited} onChange={(event) => setDraft(grants.map((item) => item === grant ? { ...item, role: event.target.value as Grant['role'] } : item))}><option value="viewer">Viewer</option><option value="editor">Editor</option></select>{owner && !grant.inherited ? <Button size="icon" variant="ghost" aria-label={`Remove ${grant.principal_id}`} onClick={() => setDraft(grants.filter((item) => item !== grant))}><X size={13} /></Button> : null}</div>)}</div>
      {owner ? <form className="grant-form" onSubmit={add}><select name="principal_type" aria-label="Principal type" defaultValue="user"><option value="user">User</option><option value="group">Group</option><option value="tenant">Tenant</option></select><input name="principal_id" aria-label="User or group id" placeholder="user-id" /><select name="role" aria-label="Grant role" defaultValue="viewer"><option value="viewer">Viewer</option><option value="editor">Editor</option></select><Button size="icon" variant="ghost" aria-label="Add grant"><Plus size={14} /></Button></form> : null}
      {error ? sharing.error ? <ErrorState {...presentError(error)} onRetry={() => void sharing.refetch()} /> : <ErrorState {...presentError(error)} /> : null}
      {owner ? <Button onClick={() => save.mutate(grants)} disabled={sharing.isPending || save.isPending}>Save sharing</Button> : <small>Inherited access is managed on the group.</small>}
    </section> : null}
  </div>
}
