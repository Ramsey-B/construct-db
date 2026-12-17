import { Plus, X } from 'lucide-react'
import { useMemo, useState, type KeyboardEvent } from 'react'

type Props = {
  label: string
  options: string[]
  values: string[]
  onChange: (values: string[]) => void
  name?: string
  placeholder?: string
  allowCreate?: boolean
  compact?: boolean
}

function normalized(value: string) {
  return value.trim().toLocaleLowerCase()
}

function pendingValues(query: string) {
  return query.split(',').map(normalized).filter(Boolean)
}

export function TagPicker({ label, options, values, onChange, name, placeholder = 'Add a tag…', allowCreate = false, compact = false }: Props) {
  const [query, setQuery] = useState('')
  const [open, setOpen] = useState(false)
  const selected = useMemo(() => new Set(values), [values])
  const suggestions = [...new Set(options.map(normalized).filter(Boolean))]
    .filter((option) => !selected.has(option) && (!query.trim() || option.includes(normalized(query))))
    .slice(0, 8)

  function addMany(rawValues: string[]) {
    const allowed = new Set(options.map(normalized))
    const additions = rawValues.map(normalized).filter((value) => value && !selected.has(value) && (allowCreate || allowed.has(value)))
    if (!additions.length) return
    onChange([...new Set([...values, ...additions])].sort())
    setQuery('')
    setOpen(false)
  }

  function add(raw: string) {
    addMany([raw])
  }

  function remove(tag: string) {
    onChange(values.filter((value) => value !== tag))
  }

  function handleKeyDown(event: KeyboardEvent<HTMLInputElement>) {
    if (event.key === 'Enter' || event.key === ',') {
      event.preventDefault()
      addMany(pendingValues(query))
    } else if (event.key === 'Backspace' && !query && values.length) {
      remove(values.at(-1)!)
    } else if (event.key === 'Escape') {
      setOpen(false)
    }
  }

  const submitted = [...new Set([...values, ...(allowCreate ? pendingValues(query) : [])])].sort()
  return (
    <div className={`tag-picker${compact ? ' tag-picker-compact' : ''}`}>
      {name ? <input type="hidden" name={name} value={submitted.join(',')} /> : null}
      <div className="tag-picker-input" onClick={() => setOpen(true)}>
        {values.map((tag) => <span className="tag-pill" key={tag}>{tag}<button type="button" aria-label={`Remove ${tag}`} onClick={(event) => { event.stopPropagation(); remove(tag) }}><X size={11} /></button></span>)}
        <input aria-label={label} value={query} placeholder={values.length ? '' : placeholder} onFocus={() => setOpen(true)} onBlur={() => window.setTimeout(() => setOpen(false), 120)} onChange={(event) => {
          const next = event.target.value
          setQuery(next)
          setOpen(true)
          if (next.endsWith(',')) addMany(pendingValues(next))
        }} onKeyDown={handleKeyDown} />
      </div>
      {open && (suggestions.length || allowCreate && normalized(query) && !selected.has(normalized(query))) ? <div className="tag-suggestions" role="listbox" aria-label={`${label} suggestions`}>
        {suggestions.map((tag) => <button type="button" role="option" key={tag} onMouseDown={(event) => event.preventDefault()} onClick={() => add(tag)}><Plus size={11} />{tag}</button>)}
        {allowCreate && normalized(query) && !suggestions.includes(normalized(query)) && !selected.has(normalized(query)) ? <button type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => add(query)}><Plus size={11} />Create “{normalized(query)}”</button> : null}
      </div> : null}
    </div>
  )
}
