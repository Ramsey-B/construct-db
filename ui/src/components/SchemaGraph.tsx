import { Maximize2, Move, ZoomIn, ZoomOut } from 'lucide-react'
import { collectionIconComponent } from './CollectionIconPicker'
import { useMemo, useRef, useState, type PointerEvent as ReactPointerEvent, type WheelEvent as ReactWheelEvent } from 'react'
import type { CollectionSummary, Relationship } from '../lib/api'
import { forceLayout, relationshipClass, relationshipLabel, tagClusterLayout, type EdgeFilter, type GraphPoint } from '../lib/catalog'

type Props = {
  icons?: Record<string, string>
  collections: CollectionSummary[]
  relationships: Relationship[]
  layoutRelationships?: Relationship[]
  selected: string | undefined
  edgeFilter: EdgeFilter
  clusterByTag: boolean
  selectedRelationship?: string | undefined
  onSelect: (collection: string) => void
  onSelectRelationship?: (relationship: Relationship) => void
}

type View = { x: number; y: number; width: number; height: number }

const GRAPH_WIDTH = 900
const GRAPH_HEIGHT = 590
const DEFAULT_VIEW: View = { x: 0, y: 0, width: GRAPH_WIDTH, height: GRAPH_HEIGHT }

function shortLabel(label: string, limit: number) {
  return label.length > limit ? `${label.slice(0, limit - 1)}…` : label
}

function clamp(value: number, minimum: number, maximum: number) {
  return Math.min(maximum, Math.max(minimum, value))
}

function nodeLabelLines(label: string) {
  const readable = label.replace(/[_-]+/g, ' ')
  if (readable.length <= 14) return [readable]
  const words = readable.split(' ')
  if (words.length > 1) return [shortLabel(words[0]!, 14), shortLabel(words.slice(1).join(' '), 14)]
  return [shortLabel(readable.slice(0, 13), 14), shortLabel(readable.slice(13), 14)]
}

function edgeGeometry(left: GraphPoint, right: GraphPoint, laneIndex: number) {
  const dx = right.x - left.x
  const dy = right.y - left.y
  const length = Math.max(Math.hypot(dx, dy), 1)
  const ux = dx / length
  const uy = dy / length
  const endpointOffset = 37
  const start = { x: left.x + ux * endpointOffset, y: left.y + uy * endpointOffset }
  const end = { x: right.x - ux * endpointOffset, y: right.y - uy * endpointOffset }
  const lane = laneIndex * 22
  const midX = (start.x + end.x) / 2 + lane
  const label = { x: midX, y: (start.y + end.y) / 2 }
  if (left.id === right.id) return { path: `M ${left.x + 25} ${left.y - 25} C ${left.x + 110} ${left.y - 110}, ${left.x - 110} ${left.y - 110}, ${left.x - 25} ${left.y - 25}`, label: { x: left.x, y: left.y - 90 } }
  return { path: `M ${start.x} ${start.y} C ${midX} ${start.y}, ${midX} ${end.y}, ${end.x} ${end.y}`, label }
}

export function SchemaGraph({ collections, relationships, layoutRelationships, selected, edgeFilter, clusterByTag, selectedRelationship, onSelect, onSelectRelationship, icons = {} }: Props) {
  const svgRef = useRef<SVGSVGElement>(null)
  const panRef = useRef<{ pointerID: number; clientX: number; clientY: number; view: View } | undefined>(undefined)
  const nodeDragRef = useRef<{ pointerID: number; id: string; clientX: number; clientY: number; moved: boolean } | undefined>(undefined)
  const layoutKey = `${clusterByTag}:${collections.map((collection) => `${collection.collection}:${collection.generation}`).join('|')}`
  const [storedView, setStoredView] = useState<{ layoutKey: string; value: View }>({ layoutKey, value: DEFAULT_VIEW })
  const [panning, setPanning] = useState(false)
  const [draggingNode, setDraggingNode] = useState<string>()
  const [storedManualPoints, setStoredManualPoints] = useState<{ layoutKey: string; value: Record<string, GraphPoint> }>({ layoutKey, value: {} })
  const clustered = useMemo(() => clusterByTag ? tagClusterLayout(collections) : undefined, [clusterByTag, collections])
  const basePoints = useMemo(() => clustered?.points ?? forceLayout(collections.map((collection) => collection.collection), layoutRelationships ?? relationships), [clustered, collections, layoutRelationships, relationships])
  const fittedView = useMemo(() => ({ x: 0, y: 0, width: Math.max(GRAPH_WIDTH, ...basePoints.map(point => point.x + 120)), height: Math.max(GRAPH_HEIGHT, ...basePoints.map(point => point.y + 120)) }), [basePoints])
  const view = storedView.layoutKey === layoutKey && storedView.value !== DEFAULT_VIEW ? storedView.value : fittedView
  const positions = useMemo(() => {
    const manualPoints = storedManualPoints.layoutKey === layoutKey ? storedManualPoints.value : {}
    return new Map(basePoints.map((point) => [point.id, manualPoints[point.id] ?? point]))
  }, [basePoints, layoutKey, storedManualPoints])

  function changeView(update: View | ((current: View) => View)) {
    setStoredView((stored) => {
      const current = stored.layoutKey === layoutKey && stored.value !== DEFAULT_VIEW ? stored.value : fittedView
      return { layoutKey, value: typeof update === 'function' ? update(current) : update }
    })
  }

  function changeManualPoints(update: Record<string, GraphPoint> | ((current: Record<string, GraphPoint>) => Record<string, GraphPoint>)) {
    setStoredManualPoints((stored) => {
      const current = stored.layoutKey === layoutKey ? stored.value : {}
      return { layoutKey, value: typeof update === 'function' ? update(current) : update }
    })
  }

  function graphPoint(clientX: number, clientY: number) {
    const svg = svgRef.current
    const matrix = svg?.getScreenCTM()?.inverse()
    if (!svg || !matrix) return undefined
    const point = svg.createSVGPoint()
    point.x = clientX
    point.y = clientY
    return point.matrixTransform(matrix)
  }

  function zoom(factor: number, anchor?: { x: number; y: number }) {
    changeView((current) => {
      const currentScale = fittedView.width / current.width
      const nextScale = clamp(currentScale * factor, 0.35, 6)
      const width = fittedView.width / nextScale
      const height = fittedView.height / nextScale
      const focus = anchor ?? { x: current.x + current.width / 2, y: current.y + current.height / 2 }
      const ratioX = (focus.x - current.x) / current.width
      const ratioY = (focus.y - current.y) / current.height
      return { x: focus.x - ratioX * width, y: focus.y - ratioY * height, width, height }
    })
  }

  function handleWheel(event: ReactWheelEvent<SVGSVGElement>) {
    event.preventDefault()
    zoom(clamp(Math.exp(-event.deltaY * 0.0012), 0.9, 1.1), graphPoint(event.clientX, event.clientY))
  }

  function startPan(event: ReactPointerEvent<SVGSVGElement>) {
    if (event.button !== 0) return
    event.currentTarget.setPointerCapture(event.pointerId)
    panRef.current = { pointerID: event.pointerId, clientX: event.clientX, clientY: event.clientY, view }
    setPanning(true)
  }

  function movePan(event: ReactPointerEvent<SVGSVGElement>) {
    const start = panRef.current
    if (!start || start.pointerID !== event.pointerId) return
    const bounds = event.currentTarget.getBoundingClientRect()
    const renderedScale = Math.min(bounds.width / start.view.width, bounds.height / start.view.height)
    changeView({ ...start.view, x: start.view.x - (event.clientX - start.clientX) / renderedScale, y: start.view.y - (event.clientY - start.clientY) / renderedScale })
  }

  function stopPan(event: ReactPointerEvent<SVGSVGElement>) {
    if (panRef.current?.pointerID !== event.pointerId) return
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId)
    panRef.current = undefined
    setPanning(false)
  }

  function startNodeDrag(event: ReactPointerEvent<SVGGElement>, id: string) {
    if (event.button !== 0) return
    event.stopPropagation()
    event.preventDefault()
    event.currentTarget.focus()
    nodeDragRef.current = { pointerID: event.pointerId, id, clientX: event.clientX, clientY: event.clientY, moved: false }
    setDraggingNode(id)
    try { svgRef.current?.setPointerCapture(event.pointerId) } catch { /* Root move handlers still support dragging inside the canvas. */ }
  }

  function moveNode(event: ReactPointerEvent<SVGElement>) {
    const drag = nodeDragRef.current
    if (!drag || drag.pointerID !== event.pointerId) return
    event.stopPropagation()
    if (Math.hypot(event.clientX - drag.clientX, event.clientY - drag.clientY) > 4) drag.moved = true
    const point = graphPoint(event.clientX, event.clientY)
    if (!point) return
    changeManualPoints((current) => ({ ...current, [drag.id]: { id: drag.id, x: point.x, y: point.y } }))
  }

  function stopNodeDrag(event: ReactPointerEvent<SVGElement>) {
    const drag = nodeDragRef.current
    if (!drag || drag.pointerID !== event.pointerId) return
    event.stopPropagation()
    if (svgRef.current?.hasPointerCapture(event.pointerId)) svgRef.current.releasePointerCapture(event.pointerId)
    nodeDragRef.current = undefined
    setDraggingNode(undefined)
    if (!drag.moved) onSelect(drag.id)
  }

  function resetGraph() {
    changeView(DEFAULT_VIEW)
    changeManualPoints({})
  }

  return (
    <div className="schema-graph" data-edge-filter={edgeFilter} data-layout={clusterByTag ? 'tag' : 'force'} data-rendered-nodes={collections.length} data-panning={panning || undefined}>
      <div className="graph-navigation">
        <span><Move size={13} />Drag canvas or nodes · scroll to zoom</span>
        <div>
          <button type="button" aria-label="Zoom out graph" onClick={() => zoom(1 / 1.15)}><ZoomOut size={15} /></button>
          <button type="button" aria-label="Zoom in graph" onClick={() => zoom(1.15)}><ZoomIn size={15} /></button>
          <button type="button" aria-label="Reset graph layout and view" onClick={resetGraph}><Maximize2 size={15} /></button>
        </div>
      </div>
      <svg ref={svgRef} viewBox={`${view.x} ${view.y} ${view.width} ${view.height}`} role="img" aria-label="Collection relationship graph" onWheel={handleWheel} onPointerDown={startPan} onPointerMove={(event) => { movePan(event); moveNode(event) }} onPointerUp={(event) => { if (nodeDragRef.current) stopNodeDrag(event); else stopPan(event) }} onPointerCancel={(event) => { if (nodeDragRef.current) stopNodeDrag(event); else stopPan(event) }}>
        <defs>
          <marker id="arrow-confirmed" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" /></marker>
          <marker id="arrow-unconfirmed" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" /></marker>
        </defs>
        {clustered ? <g className="graph-clusters">{clustered.clusters.map((cluster) => <g key={cluster.tag} data-cluster={cluster.tag}><rect x={cluster.x} y={cluster.y} width={cluster.width} height={cluster.height} rx="16" /><text x={cluster.x + 13} y={cluster.y + 21}>{cluster.tag}</text></g>)}</g> : null}
        <g className="graph-links">
          {relationships.map((relationship) => {
            const left = positions.get(relationship.definition.left.collection)
            const right = positions.get(relationship.definition.right.collection)
            if (!left || !right) return null
            const kind = relationshipClass(relationship.state)
            const label = relationshipLabel(relationship)
            const siblings = relationships.filter(edge => [edge.definition.left.collection, edge.definition.right.collection].sort().join('|') === [relationship.definition.left.collection, relationship.definition.right.collection].sort().join('|')).sort((a,b) => a.id.localeCompare(b.id))
            const geometry = edgeGeometry(left, right, siblings.findIndex(edge => edge.id === relationship.id) - (siblings.length - 1) / 2)
            return (
              <g key={relationship.id} className={`graph-link graph-link-${kind}`} data-state={relationship.state} data-selected={selectedRelationship === relationship.id || undefined} role="button" tabIndex={0} aria-label={`Inspect ${relationship.definition.left.collection} to ${relationship.definition.right.collection}: ${label} (${relationship.state})`} onPointerDown={(event) => event.stopPropagation()} onClick={(event) => { event.stopPropagation(); onSelectRelationship?.(relationship) }} onKeyDown={(event) => { if (event.key === 'Enter' || event.key === ' ') onSelectRelationship?.(relationship) }}>
                <title>{`${relationship.definition.left.collection} to ${relationship.definition.right.collection}: ${label} (${relationship.state})`}</title>
                <path className="graph-link-hit" d={geometry.path} />
                <path className="graph-link-path" d={geometry.path} markerEnd={`url(#arrow-${kind})`} />
                <text x={geometry.label.x} y={geometry.label.y - 8}>{shortLabel(label, 34)}</text>
              </g>
            )
          })}
        </g>
        <g className="graph-nodes">
          {collections.map((collection) => {
            const point = positions.get(collection.collection)
            if (!point) return null
            const active = selected === collection.collection
            const NodeIcon = collectionIconComponent(icons[collection.collection])
            const labelLines = nodeLabelLines(collection.collection)
            const degree = relationships.filter((edge) => edge.definition.left.collection === collection.collection || edge.definition.right.collection === collection.collection).length
            return (
              <g key={collection.collection} className={`schema-node${clusterByTag ? ' schema-node-clustered' : ''}`} data-active={active || undefined} data-dragging={draggingNode === collection.collection || undefined} data-collection={collection.collection} role="button" tabIndex={0} aria-label={`Open ${collection.collection}`} transform={`translate(${point.x} ${point.y})`} onPointerDown={(event) => startNodeDrag(event, collection.collection)} onKeyDown={(event) => { if (event.key === 'Enter' || event.key === ' ') onSelect(collection.collection) }}>
                <circle className="node-shell" r={active ? 39 : 32} />
                <NodeIcon className="node-icon" data-icon={icons[collection.collection] ?? 'database'} x="-13" y="-13" width="26" height="26" />
                <g className="node-degree" transform="translate(28 -27)"><circle r="11" /><text y="4">{degree}</text><title>{degree} visible relationships</title></g>
                <text className="node-name" textAnchor="middle" y="60">{labelLines.map((line, index) => <tspan x="0" dy={index === 0 ? 0 : 18} key={`${line}-${index}`}>{line}</tspan>)}</text>
              </g>
            )
          })}
        </g>
      </svg>
    </div>
  )
}
