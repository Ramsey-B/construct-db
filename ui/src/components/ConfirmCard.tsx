import { useId } from 'react'
import { AlertTriangle, Check, FilePenLine, X } from 'lucide-react'
import { Button } from './Button'

export function ConfirmCard({ title, description, confirmLabel, busy = false, busyLabel = 'Applying…', danger = false, onConfirm, onCancel }: {
  title: string
  description: string
  confirmLabel: string
  busyLabel?: string
  busy?: boolean
  danger?: boolean
  onConfirm: () => void
  onCancel: () => void
}) {
  const id = useId()
  return (
    <section className="confirm-card" data-danger={danger} role="alertdialog" aria-labelledby={`${id}-title`} aria-describedby={`${id}-description`} aria-busy={busy}>
      {danger ? <AlertTriangle aria-hidden="true" /> : <FilePenLine aria-hidden="true" />}
      <div><strong id={`${id}-title`}>{title}</strong><p id={`${id}-description`}>{description}</p></div>
      <div>
        <Button type="button" variant="ghost" onClick={onCancel} disabled={busy}><X size={14} />Cancel</Button>
        <Button type="button" variant={danger ? 'danger' : 'primary'} onClick={onConfirm} disabled={busy}><Check size={14} />{busy ? busyLabel : confirmLabel}</Button>
      </div>
    </section>
  )
}

export function Notice({ children, onClose }: { children: string; onClose: () => void }) {
  return <div className="notice-toast" role="status"><span>{children}</span><button type="button" aria-label="Dismiss notification" onClick={onClose}><X size={13} /></button></div>
}
