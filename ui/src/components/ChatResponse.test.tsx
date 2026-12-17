import { render, screen, fireEvent } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { ChatProse, ChatWork } from './ChatResponse'

describe('chat responses', () => {
  it('renders useful formatting without evaluating markup or unsafe links', () => {
    const { container } = render(<ChatProse text={'**17 devices** match.\n\n- Inspect `severity`\n- [Documentation](https://example.com/help)\n\n<script>alert(1)</script>\n[Bad](javascript:alert(1))'} />)
    expect(container.querySelector('strong')?.textContent).toBe('17 devices')
    expect(screen.getAllByRole('listitem')).toHaveLength(2)
    expect(screen.getByRole('link').getAttribute('href')).toBe('https://example.com/help')
    expect(container.querySelector('script')).toBeNull()
    expect(screen.queryByRole('link', { name: 'Bad' })).toBeNull()
  })
  it('retains failures and elapsed time after completion', () => {
    render(<ChatWork steps={[{ id: 'trend', label: 'Alert trend', kind: 'query_widget', status: 'failed', detail: 'The result has no time field.', started_at: '2026-11-18T12:00:00Z', finished_at: '2026-11-18T12:00:09Z' }]} />)
    const toggle = screen.getByRole('button', { name: /Completed with issues/ })
    expect(toggle.getAttribute('aria-expanded')).toBe('false')
    fireEvent.click(toggle)
    expect(screen.getByText('The result has no time field.')).toBeTruthy()
    expect(screen.getByText('9s')).toBeTruthy()
    expect(screen.getByText('failed')).toBeTruthy()
  })
})
