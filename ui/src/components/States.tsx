import { AlertTriangle, Box, LoaderCircle, RotateCw } from 'lucide-react'
import type { ReactNode } from 'react'
import { Button } from './Button'
import { cn } from '../lib/cn'

export function EmptyState({
  title,
  description,
  action,
}: {
  title: string
  description: string
  action?: ReactNode
}) {
  return (
    <section className="state-card" data-state="empty">
      <span className="state-icon"><Box aria-hidden="true" /></span>
      <div><h2>{title}</h2><p>{description}</p></div>
      {action}
    </section>
  )
}

export function ErrorState({
  title,
  reason,
  onRetry,
}: {
  title: string
  reason: string
  onRetry?: () => void
}) {
  return (
    <section className="state-card state-card-error" data-state="error" role="alert">
      <span className="state-icon"><AlertTriangle aria-hidden="true" /></span>
      <div><h2>{title}</h2><p>{reason}</p></div>
      {onRetry ? <Button variant="secondary" onClick={onRetry}><RotateCw size={15} />Try again</Button> : null}
    </section>
  )
}

export function LoadingState({ label = 'Loading', rows = 4 }: { label?: string; rows?: number }) {
  return (
    <section className="loading-state" data-state="loading" aria-label={label} aria-busy="true">
      <div className="loading-heading"><span className="skeleton skeleton-title" /><LoaderCircle className="busy-mark" size={16} /></div>
      <div className="skeleton skeleton-plot" />
      {Array.from({ length: rows }, (_, index) => <span className="skeleton skeleton-row" key={index} />)}
    </section>
  )
}

export function WidgetFrame({
  title,
  description,
  busy = false,
  action,
  children,
}: {
  title: string
  description?: string
  busy?: boolean
  action?: ReactNode
  children: ReactNode
}) {
  return (
    <section className={cn('widget-frame', busy && 'is-busy')}>
      <header><div><h2>{title}</h2>{description ? <p>{description}</p> : null}</div>{action}</header>
      {children}
    </section>
  )
}
