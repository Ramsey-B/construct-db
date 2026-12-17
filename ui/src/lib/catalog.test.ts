import { buildFieldTree, dedupeRelationships, displayFieldPath, fieldPathSegments, forceLayout, graphWindow, relationshipClass, relationshipLabel, tagClusterLayout, visibleRelationships } from './catalog'
import type { CatalogField, Relationship } from './api'

function edge(id: string, state: Relationship['state'], left = 'devices', right = 'users'): Relationship {
  return {
    id,
    revision: 1,
    state,
    definition: { left: { collection: left, generation: 2 }, right: { collection: right, generation: 3 }, pairs: [{ left: 'owner', right: 'id', type: 'string' }] },
    actor: 'system',
    updated_at: '2026-11-03T00:00:00Z',
  }
}

function field(field_id: string, path: string): CatalogField {
  return { field_id, path, documents: 4, occurrences: 4, types: { string: 4 }, distinct_estimate: 4, distinct_approximate: false, value_coverage_complete: true, cardinality: { coverage: 'complete', sampled: false } }
}

describe('catalog graph model', () => {
  it('keeps authority states distinct from the display filter', () => {
    expect(relationshipClass('approved')).toBe('confirmed')
    expect(relationshipClass('system_verified')).toBe('confirmed')
    expect(relationshipClass('draft')).toBe('unconfirmed')
    expect(relationshipClass('system_inferred')).toBe('unconfirmed')
    expect(relationshipClass('revoked')).toBe('revoked')
  })

  it('deduplicates incident pages and excludes revoked or off-page graph edges', () => {
    const approved = edge('approved', 'approved')
    const inferred = edge('inferred', 'system_inferred')
    const offPage = edge('off-page', 'system_verified', 'devices', 'hidden')
    const revoked = edge('revoked', 'revoked')
    const all = dedupeRelationships([[approved, inferred, offPage], [approved, revoked]])
    expect(all).toHaveLength(4)
    expect(visibleRelationships(all, 'all', new Set(['devices', 'users'])).map((item) => item.id)).toEqual(['approved', 'inferred'])
    expect(visibleRelationships(all, 'confirmed', new Set(['devices', 'users'])).map((item) => item.id)).toEqual(['approved'])
    expect(visibleRelationships(all, 'unconfirmed', new Set(['devices', 'users'])).map((item) => item.id)).toEqual(['inferred'])
  })

  it('produces stable bounded force positions', () => {
    const first = forceLayout(['devices', 'users', 'software'], [edge('owner', 'approved')])
    expect(forceLayout(['devices', 'users', 'software'], [edge('owner', 'approved')])).toEqual(first)
    expect(first.every((point) => point.x >= 74 && point.x <= 826 && point.y >= 58 && point.y <= 532)).toBe(true)
  })

  it('keeps dense graph nodes separated', () => {
    const ids = Array.from({ length: 13 }, (_, index) => `collection-${index}`)
    const relations = ids.slice(1).map((id, index) => edge(`dense-${index}`, 'system_inferred', ids[0], id))
    const points = forceLayout(ids, relations)
    const distances = points.flatMap((point, index) => points.slice(index + 1).map((other) => Math.hypot(point.x - other.x, point.y - other.y)))
    expect(Math.min(...distances)).toBeGreaterThanOrEqual(96)
  })

  it('keeps disconnected relationship components in separate neighborhoods', () => {
    const pairs = [['alerts', 'endpoints'], ['orders', 'customers'], ['samples', 'researchers']] as const
    const relations = pairs.map(([left, right], index) => edge(`component-${index}`, 'approved', left, right))
    const points = new Map(forceLayout(pairs.flat(), relations).map((point) => [point.id, point]))
    const distance = (left: string, right: string) => Math.hypot(points.get(left)!.x - points.get(right)!.x, points.get(left)!.y - points.get(right)!.y)

    for (const [left, partner] of pairs) {
      const unrelated = pairs.flat().filter((id) => id !== left && id !== partner)
      expect(distance(left, partner)).toBeLessThan(Math.min(...unrelated.map((id) => distance(left, id))))
    }
  })

  it('formats exact field paths for people while retaining unusual names', () => {
    expect(displayFieldPath('$')).toBe('Root object')
    expect(displayFieldPath('$["alertKey"]')).toBe('alertKey')
    expect(displayFieldPath('$["items"][*]["display.name"]')).toBe('items[] › display.name')
    expect(displayFieldPath('$["a\\"b"][]["value"]')).toBe('a"b[] › value')
    expect(fieldPathSegments('$["items"][*]["display.name"]')).toEqual([{ name: 'items', array: true }, { name: 'display.name', array: false }])
  })

  it('nests published fields beneath their closest published exact-path parent', () => {
    const tree = buildFieldTree([
      field('root', '$'),
      field('profile', '$["profile"]'),
      field('name', '$["profile"]["name"]'),
      field('items', '$["items"][*]'),
      field('sku', '$["items"][*]["sku"]'),
    ])
    expect(tree.map((node) => node.field.field_id)).toEqual(['root'])
    expect(tree[0]!.children.map((node) => node.field.field_id)).toEqual(['items', 'profile'])
    expect(tree[0]!.children[0]!.children[0]!.field.field_id).toBe('sku')
    expect(tree[0]!.children[1]!.children[0]!.field.field_id).toBe('name')
  })

  it('does not expose opaque field IDs as relationship labels', () => {
    const relationship = edge('opaque', 'system_inferred', 'alerts', 'endpoints')
    relationship.definition.pairs = [{ left: 'dc51c0f8923336447086', right: 'e446b91383d64470866', type: 'string' }]
    expect(relationshipLabel(relationship)).toBe('alerts ↔ endpoints · 1 field match')
  })

  it('bounds the graph window while retaining an off-window selection', () => {
    const collections = Array.from({ length: 60 }, (_, index) => ({ collection: `collection_${String(index).padStart(2, '0')}`, generation: 1 }))
    const visible = graphWindow(collections, 'collection_59', 48)
    expect(visible).toHaveLength(48)
    expect(visible.at(-1)?.collection).toBe('collection_59')
    expect(graphWindow(collections, 'collection_02', 48).at(2)?.collection).toBe('collection_02')
  })

  it('clusters visible nodes deterministically by their primary tag', () => {
    const collections = [
      { collection: 'orders', generation: 1, tags: ['commerce'] },
      { collection: 'customers', generation: 1, tags: ['commerce', 'pii'] },
      { collection: 'devices', generation: 1, tags: ['security'] },
      { collection: 'misc', generation: 1 },
    ]
    const layout = tagClusterLayout(collections)
    expect(layout.clusters.map((cluster) => cluster.tag)).toEqual(['commerce', 'security', 'untagged'])
    expect(tagClusterLayout(collections)).toEqual(layout)
    expect(layout.points).toHaveLength(4)
  })
})
