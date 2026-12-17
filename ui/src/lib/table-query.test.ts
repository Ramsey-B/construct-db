import { expect, it } from 'vitest'
import { tableQueryJSON, tableSource, type TableSource } from './table-query'
import type { InChatWidget } from './api'

const source: TableSource = { collection: 'devices', generation: 2, query: { collections: [{ collection: 'devices', generation: 2 }], relationships: [{ id: 'owner', revision: 3 }], limits: { rows: 10, bytes: 4096 }, plan: { version: 'join_tree_v1', collection: 'devices', output: 'devices', mode: 'records', relations: ['owner'], predicates: [{ side: 'devices', field: 'enabled', op: 'eq', value: true }], any_of: [{ predicates: [{ side: 'devices', field: 'label', op: 'eq', value: 'original' }] }] } } }
it('adds server controls without replacing the original selection, exact integer literals or joins', () => {
  const wire = tableQueryJSON(source, { id: 'field:n', desc: true }, [{ field: 'n', op: 'gt', value: '9007199254740993' }], [{ id: 'n', column: 'field:n', name: 'n', path: ['n'], type: 'integer' }])
  expect(wire).toContain('"value":9007199254740993')
  const parsed = JSON.parse(wire) as TableSource['query']
  expect(parsed.plan.any_of).toEqual(source.query.plan.any_of)
  expect(parsed.plan.relations).toEqual(source.query.plan.relations)
  expect(parsed.plan.predicates?.[0]).toEqual(source.query.plan.predicates?.[0])
  expect(parsed.plan.order_by).toEqual({ field: 'n', desc: true })
  expect(parsed.limits).toEqual({ rows: 100, bytes: 1048576 })
  expect(source.query.plan.order_by).toBeUndefined()
  expect(() => tableQueryJSON(source, undefined, [{ field: 'n', op: 'eq', value: '1); DROP' }], [{ id: 'n', column: 'field:n', name: 'n', path: ['n'], type: 'integer' }])).toThrow()
})
it('never replays a rounded inherited numeric predicate', () => {
  const query = structuredClone(source.query)
  query.plan.predicates = [{ side: 'devices', field: 'n', op: 'eq', value: Number("9007199254740993") }]
  const widget: InChatWidget = { version: 'in-chat-widget-v1', widget_id: 'w', result_id: 'r', title: 'Records', component: { kind: 'table', encoding: {} }, query: { version: 'query-binding-v1', request: {}, refresh_policy: 'current', provenance: { executed_queries: [query] } }, data: { columns: [], rows: [], exact_result: {} } }
  expect(tableSource(widget)).toBeUndefined()
})
