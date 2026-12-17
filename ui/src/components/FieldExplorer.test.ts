import { describe, expect, it } from 'vitest'
import type { CatalogField } from '../lib/api'
import { fieldUniqueness } from './FieldExplorer'

const measured = { occurrences: 200, distinct_estimate: 50, cardinality: { coverage: 'complete', eligible_occurrences: 100 } } as CatalogField

describe('field value variety', () => {
  it('uses the measured eligible population rather than all occurrences', () => {
    expect(fieldUniqueness(measured)).toBe(50)
    expect(fieldUniqueness({ ...measured, distinct_estimate: 150 })).toBe(100)
  })
  it('does not turn missing or incomplete measurements into a low score', () => {
    expect(fieldUniqueness({ ...measured, cardinality: { ...measured.cardinality, coverage: 'uninspected' } })).toBeUndefined()
    expect(fieldUniqueness({ ...measured, cardinality: { ...measured.cardinality, eligible_occurrences: 0 } })).toBeUndefined()
  })
})
