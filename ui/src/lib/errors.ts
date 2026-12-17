import { ApiError } from './api'

export type ErrorPresentation = {
  title: string
  reason: string
  action: 'retry' | 'sign-in' | 'reload' | 'none'
}

export function presentError(error: unknown): ErrorPresentation {
  if (error instanceof ApiError) {
    if (error.status === 401) return { title: 'Session expired', reason: error.message, action: 'sign-in' }
    if (error.status === 403) return { title: 'Access denied', reason: error.message, action: 'none' }
    if (error.status === 404) return { title: 'Not found', reason: error.message, action: 'none' }
    if (error.status === 409)
      return { title: 'This changed elsewhere', reason: 'Reload the latest version before trying again.', action: 'reload' }
    if (error.status === 410) return { title: 'This page expired', reason: error.message, action: 'reload' }
    if (error.status === 429) return { title: 'Too many requests', reason: 'Wait a moment, then try again.', action: 'retry' }
    return { title: 'ConstructDB is unavailable', reason: error.message, action: 'retry' }
  }
  return {
    title: 'Could not reach ConstructDB',
    reason: error instanceof Error ? error.message : 'Check your connection and try again.',
    action: 'retry',
  }
}
