import { useState, type SetStateAction } from 'react'

// Setters retain their originating key even if an async operation finishes after
// navigation, so a background chat never clears another chat's draft or files.
export function useKeyedState<T>(key: string, initial: T) {
  const [values, setValues] = useState<Record<string, T>>({})
  const value = values[key] ?? initial
  function setAt(target: string, next: SetStateAction<T>) {
    setValues(current => ({ ...current, [target]: typeof next === 'function' ? (next as (value: T) => T)(current[target] ?? initial) : next }))
  }
  function setValue(next: SetStateAction<T>) { setAt(key, next) }
  function move(to: string) { setValues(current => { const next = { ...current, [to]: current[key] ?? initial }; delete next[key]; return next }) }
  return [value, setValue, move, setAt] as const
}
