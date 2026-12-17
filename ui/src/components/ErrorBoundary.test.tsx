import { render, screen } from '@testing-library/react'
import { ErrorBoundary } from './ErrorBoundary'

function BrokenPane(): never {
  throw new Error('render failed')
}

describe('ErrorBoundary', () => {
  it('contains a pane failure', () => {
    const error = console.error
    console.error = () => undefined
    render(<div><span>Shell remains</span><ErrorBoundary area="Graph"><BrokenPane /></ErrorBoundary></div>)
    console.error = error
    expect(screen.getByText('Shell remains')).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'Graph stopped rendering' })).toBeInTheDocument()
  })
})
