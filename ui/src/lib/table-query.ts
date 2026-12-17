import { fieldPathSegments } from './catalog'
import type { CatalogField, InChatWidget } from './api'

export type TableQuery = {
  plan: { version: string; collection: string; output: string; mode: string; group_by?: string[]; predicates?: TablePredicate[]; order_by?: { field?: string; desc?: boolean }; [key: string]: unknown }
  collections: Array<{ collection: string; generation: number }>
  limits: { rows: number; bytes: number }
  [key: string]: unknown
}
export type TablePredicate = { side: string; field: string; op: string; value?: unknown }
export type TableField = { id: string; column: string; name: string; path: string[]; type: 'string' | 'integer' | 'boolean'; format?: string | undefined }
export type TableFilter = { field: string; op: string; value: string }
export type TableSort = { id: string; desc: boolean }
export type TableSource = { query: TableQuery; collection: string; generation: number; snapshot?: { collection: string; token: string } }

function object(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined
}
export function tableSource(widget: InChatWidget): TableSource | undefined {
  const follow = object(widget.query.provenance.follow_up)
  const executed = widget.query.provenance.executed_queries
  const candidate = Array.isArray(executed) && executed.length === 1 ? (executed as unknown[])[0] : follow?.query
  const query = object(candidate) as TableQuery | undefined
  if (!query || query.plan?.version !== 'join_tree_v1' || query.plan.mode !== 'records' || query.plan.group_by?.length || !Array.isArray(query.collections)) return undefined
  // An older saved response parsed without lossless numbers must never be
  // replayed with a rounded selection predicate.
  const unsafe = (value: unknown): boolean => typeof value === 'number' ? !Number.isSafeInteger(value) : Array.isArray(value) ? value.some(unsafe) : value !== null && typeof value === 'object' ? Object.values(value).some(unsafe) : false
  if (unsafe(query)) return undefined
  const collection = query.plan.collection
  const generation = query.collections.find(item => item.collection === collection)?.generation
  if (!generation) return undefined
  const exact = object(widget.data.exact_result)
  const snapshot = object(exact?.snapshot) ?? object(widget.query.snapshot) ?? object(follow?.snapshot)
  if (widget.query.refresh_policy === 'retained_snapshot' && !snapshot) return undefined
  return { query, collection, generation, ...(typeof snapshot?.token === 'string' && typeof snapshot.collection === 'string' ? { snapshot: { token: snapshot.token, collection: snapshot.collection } } : {}) }
}
export function tableFields(fields: CatalogField[]): TableField[] {
  return fields.flatMap(field => {
    const path = fieldPathSegments(field.path)
    const types = Object.entries(field.types).filter(([type, count]) => type !== 'null' && count > 0).map(([type]) => type)
    if (!path?.length || path.some(item => item.array) || field.array_ancestors?.length || types.length !== 1 || !field.value_coverage_complete) return []
    const type = types[0] === 'number' && field.number_kinds?.int64 === field.types.number ? 'integer' : types[0]
    if (type !== 'string' && type !== 'integer' && type !== 'boolean') return []
    const names = path.map(item => item.name)
    return [{ id: field.field_id, column: names.length === 1 ? `field:${names[0]}` : `path:${JSON.stringify(names)}`, name: names.join('.'), path: names, type, format: Object.keys(field.formats ?? {}).find(format => format === 'iso-date' || format === 'rfc3339-date-time') }]
  })
}
// Compose additional constraints with the exact original plan, including OR
// branches and joins. No model call, SQL, or fetched-record filtering is involved.
export function tableQueryJSON(source: TableSource, sort: TableSort | undefined, filters: TableFilter[], fields: TableField[]): string {
  const query = structuredClone(source.query)
  query.limits = { rows: 100, bytes: 1 << 20 }
  delete query.plan.order_by
  if (sort) {
    const field = fields.find(field => field.column === sort.id)
    if (!field && sort.id !== 'record:id') throw new Error('This column does not support backend sorting.')
    query.plan.order_by = { ...(field ? { field: field.id } : {}), desc: sort.desc }
  }
  // JSON.rawJSON is not available in every browser. Integer literals are spliced
  // into the serialized predicates after validation, preserving all int64 digits.
  const extra = filters.map(filter => {
    const field = fields.find(field => field.id === filter.field)
    if (!field) throw new Error('Choose a filter column.')
    const base = { side: source.collection, field: field.id, op: filter.op }
    if (['null', 'missing', 'not_null'].includes(filter.op)) return JSON.stringify(base)
    if (field.type === 'integer') {
      if (!/^-?(0|[1-9][0-9]*)$/.test(filter.value) || BigInt(filter.value) < -(1n << 63n) || BigInt(filter.value) >= 1n << 63n) throw new Error('Enter a whole number in the supported 64-bit range.')
      return `${JSON.stringify(base).slice(0, -1)},"value":${filter.value}}`
    }
    if (field.type === 'boolean' && !['true', 'false'].includes(filter.value)) throw new Error('Choose true or false.')
    return JSON.stringify({ ...base, value: field.type === 'boolean' ? filter.value === 'true' : filter.value })
  })
  if ((query.plan.predicates?.length ?? 0) + extra.length > 16) throw new Error('This query has reached its filter limit.')
  // Build the plan object explicitly rather than using placeholder replacement.
  const { predicates = [], ...plan } = query.plan
  const { plan: _plan, ...binding } = query
  void _plan
  const planJSON = `${JSON.stringify(plan).slice(0, -1)},"predicates":[${[...predicates.map(item => JSON.stringify(item)), ...extra].join(',')}]}`
  return `${JSON.stringify(binding).slice(0, -1)},"plan":${planJSON}}`
}
