import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { ConfirmCard, Notice } from './ConfirmCard'

describe('mutation feedback', () => {
  it('requires an explicit confirmation click', () => {
    const confirm = vi.fn()
    const cancel = vi.fn()
    render(<ConfirmCard title="Revoke edge?" description="This writes a tombstone." confirmLabel="Revoke" danger onConfirm={confirm} onCancel={cancel} />)
    expect(screen.getByRole('alertdialog')).toHaveTextContent('This writes a tombstone.')
    fireEvent.click(screen.getByRole('button', { name: 'Revoke' }))
    expect(confirm).toHaveBeenCalledOnce()
    expect(cancel).not.toHaveBeenCalled()
  })

  it('labels simultaneous reviews independently and distinguishes preparation from application', () => {
    render(<><ConfirmCard title="First note" description="First scope" confirmLabel="Save draft" onConfirm={vi.fn()} onCancel={vi.fn()} /><ConfirmCard title="Second note" description="Second scope" confirmLabel="Save draft" busy busyLabel="Preparing review…" onConfirm={vi.fn()} onCancel={vi.fn()} /></>)
    expect(screen.getByRole('alertdialog', { name: 'First note' })).toHaveAccessibleDescription('First scope')
    expect(screen.getByRole('alertdialog', { name: 'Second note' })).toHaveAccessibleDescription('Second scope')
    expect(screen.getByRole('button', { name: 'Preparing review…' })).toBeDisabled()
    expect(screen.queryByText('Applying…')).not.toBeInTheDocument()
  })

  it('announces and dismisses successful writes', () => {
    const close = vi.fn()
    render(<Notice onClose={close}>Tags saved at revision 4.</Notice>)
    expect(screen.getByRole('status')).toHaveTextContent('revision 4')
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss notification' }))
    expect(close).toHaveBeenCalledOnce()
  })
})
