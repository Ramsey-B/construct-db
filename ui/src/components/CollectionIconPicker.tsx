import { AlertTriangle, Box, ChartColumn, Cloud, Database, FileText, FlaskConical, Globe, KeyRound, Monitor, Network, Package, Server, Shield, User, Users } from 'lucide-react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { saveCollectionIcon, searchCollectionIcons } from '../lib/api'

export const collectionIcons = [
  { id: 'database', label: 'Collection (default)', Icon: Database },
  { id: 'device', label: 'Device', Icon: Monitor },
  { id: 'users', label: 'People', Icon: Users },
  { id: 'user', label: 'Person', Icon: User },
  { id: 'software', label: 'Software', Icon: Box },
  { id: 'server', label: 'Server', Icon: Server },
  { id: 'cloud', label: 'Cloud', Icon: Cloud },
  { id: 'shield', label: 'Shield', Icon: Shield },
  { id: 'alert', label: 'Alert', Icon: AlertTriangle },
  { id: 'key', label: 'Key', Icon: KeyRound },
  { id: 'package', label: 'Package', Icon: Package },
  { id: 'document', label: 'Document', Icon: FileText },
  { id: 'network', label: 'Network', Icon: Network },
  { id: 'globe', label: 'Globe', Icon: Globe },
  { id: 'chart', label: 'Chart', Icon: ChartColumn },
  { id: 'flask', label: 'Flask', Icon: FlaskConical },
]

export function collectionIconComponent(id?: string) {
  return collectionIcons.find((option) => option.id === id)?.Icon ?? Database
}

export function CollectionIconPicker({ token, collection }: { token: string; collection: string }) {
  const client = useQueryClient()
  const query = useQuery({ queryKey: ['collection-icons', token, [collection]], queryFn: () => searchCollectionIcons(token, [collection]), retry: false })
  const current = query.data?.icons.find((item) => item.collection === collection)
  const mutation = useMutation({
    mutationFn: (icon: string) => saveCollectionIcon(token, collection, icon, current?.revision ?? 0),
    onSuccess: async (saved) => {
      client.setQueryData(['collection-icons', token, [collection]], { icons: [saved] })
      await client.invalidateQueries({ queryKey: ['collection-icons', token] })
    },
  })
  return <section className="collection-icon-picker" aria-label="Collection icon">
    <h3>Collection icon</h3>
    <p>Change the icon for everyone in this workspace. Your choice is kept.</p>
    {query.isError ? <div role="alert">Could not load the saved icon. <button onClick={() => void query.refetch()}>Retry</button></div> : <div className="icon-options">
      {collectionIcons.map(({ id, label, Icon }) => <button key={id} type="button" aria-label={`Use ${label} icon`} aria-pressed={(current?.icon ?? 'database') === id} disabled={query.isPending || mutation.isPending} onClick={() => mutation.mutate(id)}><Icon size={22} /><span>{label}</span></button>)}
    </div>}
    {mutation.isError ? <div role="alert">{mutation.error.message} <button onClick={() => { mutation.reset(); void query.refetch() }}>Reload choice</button></div> : null}
    <span role="status">{mutation.isPending ? 'Saving icon…' : mutation.isSuccess ? 'Icon saved.' : ''}</span>
  </section>
}
