import type { CatalogField, CollectionSummary, Relationship, RelationshipState } from './api'

export const GRAPH_VISIBLE_NODE_LIMIT = 48
export const GRAPH_EDGE_BATCH_NODE_LIMIT = 8

export type EdgeFilter = 'all' | 'confirmed' | 'unconfirmed'

export function relationshipClass(state: RelationshipState): Exclude<EdgeFilter, 'all'> | 'revoked' {
  if (state === 'approved' || state === 'system_verified') return 'confirmed'
  if (state === 'revoked') return 'revoked'
  return 'unconfirmed'
}

export function relationshipStateLabel(state: RelationshipState) {
  return {
    approved: 'Approved',
    draft: 'Draft',
    revoked: 'Revoked',
    system_verified: 'System verified',
    system_inferred: 'System inferred',
  }[state]
}

export function relationshipLabel(relationship: Relationship) {
  if (relationship.definition.description?.trim()) return relationship.definition.description.trim()
  const pairs = relationship.definition.pairs.map((pair) => {
    const left = readableFieldReference(pair.left)
    const right = readableFieldReference(pair.right)
    return left && right ? `${left} ↔ ${right}` : undefined
  })
  if (pairs.every(Boolean)) return pairs.join(' + ')
  const count = relationship.definition.pairs.length
  return `${relationship.definition.left.collection} ↔ ${relationship.definition.right.collection} · ${count} field ${count === 1 ? 'match' : 'matches'}`
}

function readableFieldReference(value: string | undefined) {
  if (!value) return 'constructed key'
  if (value.startsWith('$')) return displayFieldPath(value)
  if (/^[a-f\d]{20,}$/i.test(value) || value.length > 48) return undefined
  return value
}

export type FieldPathSegment = { name: string; array: boolean }

export function fieldPathSegments(path: string): FieldPathSegment[] | undefined {
  if (path === '$') return []
  if (!path.startsWith('$')) return undefined
  const segments: FieldPathSegment[] = []
  let index = 1
  while (index < path.length) {
    if (path.startsWith('[*]', index) || path.startsWith('[]', index)) {
      if (segments.length === 0) segments.push({ name: 'Items', array: true })
      else segments[segments.length - 1]!.array = true
      index += path.startsWith('[*]', index) ? 3 : 2
      continue
    }
    if (path[index] !== '[' || path[index + 1] !== '"') return undefined
    const stringStart = index + 1
    let stringEnd = stringStart + 1
    let escaped = false
    for (; stringEnd < path.length; stringEnd += 1) {
      const character = path[stringEnd]!
      if (!escaped && character === '"') break
      if (!escaped && character === '\\') escaped = true
      else escaped = false
    }
    if (stringEnd >= path.length || path[stringEnd + 1] !== ']') return undefined
    try {
      segments.push({ name: JSON.parse(path.slice(stringStart, stringEnd + 1)) as string, array: false })
    } catch {
      return undefined
    }
    index = stringEnd + 2
  }
  return segments
}

/** Turn an exact API path into a display-only breadcrumb without changing identity. */
export function displayFieldPath(path: string) {
  const segments = fieldPathSegments(path)
  if (!segments) return path
  if (segments.length === 0) return 'Root object'
  return segments.map((segment) => `${segment.name}${segment.array ? '[]' : ''}`).join(' › ')
}

export type FieldTreeNode = { field: CatalogField; children: FieldTreeNode[] }

/** Build a display hierarchy only from published exact paths. Field IDs remain authoritative. */
export function buildFieldTree(fields: CatalogField[]): FieldTreeNode[] {
  const nodes = new Map(fields.map((field) => [field.path, { field, children: [] as FieldTreeNode[] }]))
  const roots: FieldTreeNode[] = []
  for (const node of [...nodes.values()].sort((left, right) => left.field.path.localeCompare(right.field.path))) {
    const parent = [...nodes.values()]
      .filter((candidate) => candidate !== node && (candidate.field.path === '$' ? node.field.path.startsWith('$[') : node.field.path.startsWith(`${candidate.field.path}[`)))
      .sort((left, right) => right.field.path.length - left.field.path.length)[0]
    if (parent) parent.children.push(node)
    else roots.push(node)
  }
  const sortNodes = (items: FieldTreeNode[]) => items.sort((left, right) => left.field.path.localeCompare(right.field.path)).forEach((item) => sortNodes(item.children))
  sortNodes(roots)
  return roots
}

export function dedupeRelationships(pages: Array<Relationship[] | undefined>) {
  const byID = new Map<string, Relationship>()
  for (const relations of pages) {
    for (const relationship of relations ?? []) byID.set(relationship.id, relationship)
  }
  return [...byID.values()].sort((left, right) => left.id.localeCompare(right.id))
}

export function visibleRelationships(relations: Relationship[], filter: EdgeFilter, visibleCollections: Set<string>) {
  return relations.filter((relationship) => {
    const kind = relationshipClass(relationship.state)
    return kind !== 'revoked' && (filter === 'all' || kind === filter) && visibleCollections.has(relationship.definition.left.collection) && visibleCollections.has(relationship.definition.right.collection)
  })
}

export type GraphPoint = { id: string; x: number; y: number }
export type GraphCluster = { tag: string; x: number; y: number; width: number; height: number }

export function graphWindow(collections: CollectionSummary[], selected?: string, limit = GRAPH_VISIBLE_NODE_LIMIT) {
  if (collections.length <= limit) return collections
  const window = collections.slice(0, limit)
  const selectedCollection = selected ? collections.find((collection) => collection.collection === selected) : undefined
  if (selectedCollection && !window.some((collection) => collection.collection === selected)) window[window.length - 1] = selectedCollection
  return window
}

function primaryTag(collection: CollectionSummary) {
  return [...(collection.tags ?? [])].sort()[0] ?? 'untagged'
}

// Lay out each connected component in deterministic breadth-first layers.
// Space includes the full node label box; the canvas grows instead of compressing
// nodes into a fixed rectangle. Confirmed links define the primary neighborhoods.
export function forceLayout(ids: string[], relationships: Relationship[], width = 900, height = 590): GraphPoint[] {
  if (!ids.length) return []
  const visible = new Set(ids)
  const confirmed = relationships.filter(edge => relationshipClass(edge.state) === 'confirmed')
  const structure = confirmed.length ? confirmed : relationships
  const neighbors = new Map(ids.map(id => [id, new Set<string>()]))
  for (const edge of structure) {
    const a = edge.definition.left.collection, b = edge.definition.right.collection
    if (a !== b && visible.has(a) && visible.has(b)) { neighbors.get(a)!.add(b); neighbors.get(b)!.add(a) }
  }
  const remaining = new Set(ids)
  const groups: string[][][] = []
  while (remaining.size) {
    const root = [...remaining].sort((a,b) => neighbors.get(b)!.size - neighbors.get(a)!.size || a.localeCompare(b))[0]!
    let level = [root]
    remaining.delete(root)
    const layers: string[][] = []
    while (level.length) {
      layers.push(level)
      const next: string[] = []
      for (const id of level) for (const peer of [...neighbors.get(id)!].sort()) if (remaining.delete(peer)) next.push(peer)
      level = next
    }
    groups.push(layers)
  }
  const points: GraphPoint[] = []
  const columns = groups.length > 1 ? 2 : 1
  let x = 100, y = 100, rowHeight = 0
  groups.forEach((layers, index) => {
    const tallest = Math.max(...layers.map(level => level.length))
    const groupWidth = Math.max(220, layers.length * 230)
    const groupHeight = Math.max(160, tallest * 145)
    layers.forEach((level, depth) => level.forEach((id, row) => points.push({ id, x: x + depth * 230, y: y + (groupHeight - level.length * 145) / 2 + row * 145 })))
    rowHeight = Math.max(rowHeight, groupHeight)
    if ((index + 1) % columns === 0) { y += rowHeight + 85; x = 100; rowHeight = 0 }
    else x += groupWidth + 100
  })
  // Center a small graph in its initial viewport without shrinking its spacing.
  const maxX = Math.max(...points.map(p => p.x)), maxY = Math.max(...points.map(p => p.y))
  const offsetX = Math.max(0, (width - maxX - 100) / 2), offsetY = Math.max(0, (height - maxY - 100) / 2)
  return points.map(point => ({ ...point, x: point.x + offsetX, y: point.y + offsetY }))
}

export function tagClusterLayout(collections: CollectionSummary[], width = 900, height = 590): { points: GraphPoint[]; clusters: GraphCluster[] } {
  const groups = new Map<string, CollectionSummary[]>()
  for (const collection of collections) { const tag = primaryTag(collection); groups.set(tag, [...(groups.get(tag) ?? []), collection]) }
  const points: GraphPoint[] = [], clusters: GraphCluster[] = []
  let top = 40
  for (const [tag, members] of [...groups].sort(([a],[b]) => a.localeCompare(b))) {
    const columns = Math.min(4, members.length), rows = Math.ceil(members.length / columns)
    const clusterHeight = rows * 145 + 65
    clusters.push({ tag, x: 20, y: top, width: Math.max(width - 40, columns * 210 + 40), height: clusterHeight })
    members.sort((a,b) => a.collection.localeCompare(b.collection)).forEach((member,index) => points.push({ id: member.collection, x: 125 + index % columns * 210, y: top + 75 + Math.floor(index / columns) * 145 }))
    top += clusterHeight + 30
  }
  void height
  return { points, clusters }
}
