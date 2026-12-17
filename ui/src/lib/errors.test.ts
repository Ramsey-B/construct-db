import { ApiError } from './api'
import { presentError } from './errors'

describe('error presentation', () => {
  it.each([
    [401, 'sign-in', 'Session expired'],
    [409, 'reload', 'This changed elsewhere'],
    [410, 'reload', 'This page expired'],
    [429, 'retry', 'Too many requests'],
    [503, 'retry', 'ConstructDB is unavailable'],
  ] as const)('maps HTTP %s to one shared state', (status, action, title) => {
    expect(presentError(new ApiError(status, 'failed', 'reason'))).toMatchObject({ action, title })
  })
})
