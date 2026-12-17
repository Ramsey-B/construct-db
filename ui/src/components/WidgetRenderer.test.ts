import { describe, expect, it } from 'vitest'
import type { InChatWidget } from '../lib/api'
import { widgetChartOption, widgetTableColumns, recordObject, recordJSON } from './WidgetRenderer'

function widget(kind: InChatWidget['component']['kind'], rows: Array<Record<string, unknown>>): InChatWidget {
  return {
    version: 'in-chat-widget-v1', widget_id: 'widget_exact', result_id: 'result_exact', title: 'Exact widget',
    component: { kind, encoding: { x: 'group_1', y: 'count', value: 'count' }, options: {} },
    query: { version: 'query-binding-v1', request: { question: 'count grouped' }, refresh_policy: 'current', provenance: {} },
    data: { columns: [{ name: 'group_1', type: 'string', ordered: true }, { name: 'count', type: 'number' }], rows, exact_result: { groups: [] } },
  }
}

describe('widget registry', () => {
  it('maps exact grouped values into pie slices without aggregation', () => {
    const option = widgetChartOption(widget('pie', [{ group_1: 'Windows', count: 3 }, { group_1: 'macOS', count: 1 }])) as { series: Array<{ data: Array<{ name: string; value: number }> }> }
    expect(option.series[0]?.data).toEqual([{ name: 'Windows', value: 3 }, { name: 'macOS', value: 1 }])
  })

  it('orders line points by the bound x role before rendering', () => {
    const option = widgetChartOption(widget('line', [{ group_1: '2026-11-02T00:00:00Z', count: 2 }, { group_1: '2026-11-01T00:00:00Z', count: 1 }])) as { xAxis: { data: string[] }; series: Array<{ data: number[] }> }
    expect(option.xAxis.data).toEqual(['2026-11-01T00:00:00Z', '2026-11-02T00:00:00Z'])
    expect(option.series[0]?.data).toEqual([1, 2])
  })
})


describe('record table columns', () => {
  it('shows literal record fields without confusing them with storage metadata', () => {
    const raw = JSON.parse('{"id":"business-id","a.b":false,"raw":null,"__proto__":"literal","nested":{"value":2}}') as Record<string, unknown>
    const row = { id: 'storage-id', raw }
    const columns = widgetTableColumns(['id', 'raw'], [row, { id: 'second', raw: { other: 0 } }])
    expect(columns.map((column) => column.header)).toEqual(['id', 'a.b', 'raw', '__proto__', 'nested', 'other', 'Record ID', 'Full record'])
    expect(columns.map((column) => column.value(row))).toEqual(['business-id', false, null, 'literal', { value: 2 }, undefined, 'storage-id', raw])
    expect(columns.find((column) => column.header === '__proto__')?.value({ raw: {} })).toBeUndefined()
  })

  it('bounds wide records while retaining access to the complete document', () => {
    const row = { id: 'one', raw: Object.fromEntries(Array.from({ length: 1100 }, (_, index) => [`field${index}`, index])) }
    const columns = widgetTableColumns(['id', 'raw'], [row])
    expect(columns).toHaveLength(1002)
    expect(columns.at(-1)?.value(row)).toBe(row.raw)
    expect(widgetTableColumns(['group_1', 'count'], [{ group_1: 'active', count: 4 }]).map((column) => column.header)).toEqual(['group_1', 'count'])
    expect(widgetTableColumns(['raw'], [row]).map((column) => column.header)).toEqual(['raw'])
    expect(widgetTableColumns(['id', 'raw'], []).map((column) => column.header)).toEqual(['id', 'raw'])
  })
})


it('displays original JSON text records without rounding numbers or rewriting strings', () => {
  const raw = String.raw`{"large":9007199254740993,"decimal":0.1234567890123456789,"label":"123 and \"456\"","null":null,"flag":false,"array":[1,2]}`
  const row = { id: 'record', raw }
  const columns = widgetTableColumns(['id', 'raw'], [row])
  expect(columns.slice(0, 5).map((column) => column.value(row))).toEqual(['9007199254740993', '0.1234567890123456789', '123 and "456"', null, false])
  expect(recordJSON(columns[5]?.value(row))).toBe('[1,2]')
  expect(columns.at(-1)?.value(row)).toBe(raw)
  expect(recordObject('not JSON')).toBeUndefined()
  expect(recordObject('null')).toBeUndefined()
  expect(recordObject('[1,2]')).toBeUndefined()
})
