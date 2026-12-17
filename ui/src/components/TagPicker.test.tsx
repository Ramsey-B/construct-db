import { fireEvent, render, screen } from '@testing-library/react'
import { useState } from 'react'
import { describe, expect, it } from 'vitest'
import { TagPicker } from './TagPicker'

function ControlledPicker({ allowCreate = false }: { allowCreate?: boolean }) {
  const [values, setValues] = useState(['security'])
  return <TagPicker label="Tags" name="tags" options={['commerce', 'research', 'security']} values={values} onChange={setValues} allowCreate={allowCreate} />
}

describe('TagPicker', () => {
  it('adds multiple suggestions and removes selected pills', () => {
    render(<ControlledPicker />)
    fireEvent.focus(screen.getByLabelText('Tags'))
    fireEvent.click(screen.getByRole('option', { name: 'commerce' }))
    fireEvent.click(screen.getByLabelText('Tags'))
    fireEvent.click(screen.getByRole('option', { name: 'research' }))
    expect(screen.getByDisplayValue('commerce,research,security')).toHaveAttribute('name', 'tags')

    fireEvent.click(screen.getByRole('button', { name: 'Remove security' }))
    expect(screen.getByDisplayValue('commerce,research')).toHaveAttribute('name', 'tags')
  })

  it('creates tags from comma-separated input while preserving pills', () => {
    render(<ControlledPicker allowCreate />)
    fireEvent.change(screen.getByLabelText('Tags'), { target: { value: 'managed, critical,' } })
    expect(screen.getByDisplayValue('critical,managed,security')).toHaveAttribute('name', 'tags')
    expect(screen.getByText('managed')).toBeInTheDocument()
    expect(screen.getByText('critical')).toBeInTheDocument()
  })
})
