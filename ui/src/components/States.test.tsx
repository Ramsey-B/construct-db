import { render, screen } from '@testing-library/react'
import { EmptyState, ErrorState, LoadingState, WidgetFrame } from './States'

describe('shared UI states', () => {
  it('renders actionable empty state copy', () => {
    render(<EmptyState title="No dashboards" description="Pin a widget to begin." action={<button>Ask a question</button>} />)
    expect(screen.getByRole('heading', { name: 'No dashboards' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Ask a question' })).toBeInTheDocument()
  })

  it('uses a shaped busy region rather than a lone spinner', () => {
    const { container } = render(<LoadingState label="Loading schema" rows={3} />)
    expect(screen.getByLabelText('Loading schema')).toHaveAttribute('aria-busy', 'true')
    expect(container.querySelectorAll('.skeleton')).toHaveLength(5)
  })

  it('keeps errors and widget chrome reusable', () => {
    render(<WidgetFrame title="Device count"><ErrorState title="Could not bind" reason="Numeric y is missing." /></WidgetFrame>)
    expect(screen.getByRole('heading', { name: 'Device count' })).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent('Numeric y is missing.')
  })
})
