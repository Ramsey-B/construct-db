import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import { useNavigate, useSearch } from '@tanstack/react-router'
import { Boxes, Filter, RefreshCw, Search } from 'lucide-react'
import { useEffect, useMemo, useRef, type FormEvent } from 'react'
import { Button } from '../components/Button'
import { CatalogDetails } from '../components/CatalogDetails'
import { ConnectionCard } from '../components/ConnectionCard'
import { PageHeader } from '../components/PageHeader'
import { SchemaGraph } from '../components/SchemaGraph'
import { EmptyState, ErrorState, LoadingState } from '../components/States'
import { TagPicker } from '../components/TagPicker'
import { getCollectionDetails, searchCollectionIcons, searchCollections, searchRelationshipGraph, type CollectionSummary, type Relationship } from '../lib/api'
import { dedupeRelationships, GRAPH_EDGE_BATCH_NODE_LIMIT, graphWindow, relationshipClass, visibleRelationships } from '../lib/catalog'
import { presentError } from '../lib/errors'
import { useAuth } from '../lib/auth'
import { useUiScreen } from '../lib/ui-context'

export function CatalogPage() {
  const { token } = useAuth()
  const { publish } = useUiScreen()
  const search = useSearch({ from: '/catalog' })
  const navigate = useNavigate({ from: '/catalog' })
  const selectedTags = useMemo(() => search.tag?.split(',').map((tag) => tag.trim()).filter(Boolean) ?? [], [search.tag])
  const catalog = useInfiniteQuery({
    queryKey: ['collections', token, search.q, search.tag],
    queryFn: ({ pageParam }) => searchCollections(token, { text: search.q, tags: selectedTags.length ? selectedTags : undefined, after_collection: pageParam, limit: 100 }),
    initialPageParam: '',
    getNextPageParam: (page) => page.next_collection,
    enabled: token.length > 0,
    retry: false,
  })
  const collections = useMemo(() => catalog.data?.pages.flatMap((page) => page.collections) ?? [], [catalog.data?.pages])
  const loadedIDs = useMemo(() => new Set(collections.map((collection) => collection.collection)), [collections])
  const selectedLookup = useQuery({
    queryKey: ['collection-exact', token, search.collection],
    queryFn: () => searchCollections(token, { exact_collection: search.collection, limit: 1 }),
    enabled: token.length > 0 && Boolean(search.collection) && !loadedIDs.has(search.collection ?? ''),
    retry: false,
  })
  const selectedCollection: CollectionSummary | undefined = collections.find((collection) => collection.collection === search.collection) ?? selectedLookup.data?.collections[0]
  const graphCollections = useMemo(() => graphWindow(selectedCollection && !loadedIDs.has(selectedCollection.collection) ? [...collections, selectedCollection] : collections, search.collection), [collections, loadedIDs, search.collection, selectedCollection])
  const graphCollectionIDs = useMemo(() => graphCollections.map((collection) => collection.collection), [graphCollections])
  const iconQuery = useQuery({
    queryKey: ['collection-icons', token, graphCollectionIDs],
    queryFn: () => searchCollectionIcons(token, graphCollectionIDs),
    enabled: Boolean(token) && graphCollectionIDs.length > 0,
    retry: false,
  })
  const icons = Object.fromEntries((iconQuery.data?.icons ?? []).map((item) => [item.collection, item.icon]))
  const graphVisibleIDs = useMemo(() => new Set(graphCollectionIDs), [graphCollectionIDs])
  const graphRelationshipsQuery = useInfiniteQuery({
    queryKey: ['relationship-graph', token, graphCollectionIDs],
    queryFn: async ({ pageParam }) => {
      const batch = graphCollectionIDs.slice(pageParam, pageParam + GRAPH_EDGE_BATCH_NODE_LIMIT)
      const pages = await searchRelationshipGraph(token, batch, 1)
      const nextOffset = pageParam + batch.length
      return { relations: dedupeRelationships(pages.map((page) => page.relations)), nextOffset: nextOffset < graphCollectionIDs.length ? nextOffset : undefined }
    },
    initialPageParam: 0,
    getNextPageParam: (page) => page.nextOffset,
    enabled: token.length > 0 && graphCollectionIDs.length > 0,
    retry: false,
    staleTime: 30_000,
  })
  const fetchNextRelationshipPage = graphRelationshipsQuery.fetchNextPage
  const hasNextRelationshipPage = graphRelationshipsQuery.hasNextPage
  const fetchingNextRelationshipPage = graphRelationshipsQuery.isFetchingNextPage
  const details = useQuery({
    queryKey: ['collection-details', token, search.collection],
    queryFn: () => getCollectionDetails(token, search.collection ?? ''),
    enabled: token.length > 0 && Boolean(selectedCollection),
    retry: false,
  })
  const allRelationships = dedupeRelationships([...(graphRelationshipsQuery.data?.pages.map((page) => page.relations) ?? []), details.data?.relationshipMutations])
  const graphRelationships = visibleRelationships(allRelationships, search.edges, graphVisibleIDs)
  const layoutRelationships = visibleRelationships(allRelationships, 'all', graphVisibleIDs)
  const incidentRelationships = allRelationships.filter((relationship) => relationship.definition.left.collection === search.collection || relationship.definition.right.collection === search.collection)
  const peerCollections = [...collections]
  for (const relationship of incidentRelationships) {
    for (const endpoint of [relationship.definition.left, relationship.definition.right]) {
      if (!peerCollections.some((candidate) => candidate.collection === endpoint.collection)) peerCollections.push({ collection: endpoint.collection, generation: endpoint.generation })
    }
  }
  const knownTags = useRef(new Set<string>())
  for (const tag of [...collections.flatMap((collection) => collection.tags ?? []), ...selectedTags]) knownTags.current.add(tag)
  const tagOptions = [...knownTags.current].sort()
  const relationshipError = graphRelationshipsQuery.error
  const detailsError = selectedLookup.error ?? details.error
  const detailsLoading = Boolean(search.collection) && (selectedLookup.isPending && !selectedCollection || details.isPending)
  useEffect(() => {
    if (hasNextRelationshipPage && !fetchingNextRelationshipPage) void fetchNextRelationshipPage()
  }, [fetchNextRelationshipPage, fetchingNextRelationshipPage, hasNextRelationshipPage])
  useEffect(() => {
    if (!search.q || search.collection || catalog.isFetching || collections.length === 0) return
    const normalized = search.q.toLocaleLowerCase()
    const match = collections.find((collection) => collection.collection.toLocaleLowerCase() === normalized) ?? collections[0]
    if (match) void navigate({ replace: true, search: (previous) => ({ ...previous, collection: match.collection }) })
  }, [catalog.isFetching, collections, navigate, search.collection, search.q])
  // The catalog is an external screen source for the persistent agent shell.
  useEffect(() => {
    publish({
      version: 'ui-context-v1',
      route: '/catalog',
      search: {
        edges: search.edges,
        ...(search.q ? { q: search.q } : {}),
        ...(search.tag ? { tag: search.tag } : {}),
        ...(search.collection ? { collection: search.collection } : {}),
        ...(search.cluster ? { cluster: search.cluster } : {}),
      },
      ...(selectedCollection ? { selected_collection_id: selectedCollection.collection } : {}),
      edge_filter: search.edges,
      visible_node_ids: graphCollectionIDs,
      in_view: {
        ...(selectedCollection ? { schema: { id: selectedCollection.collection, name: selectedCollection.collection, kind: 'collection', generation: selectedCollection.generation } } : {}),
        visible_collection_ids: graphCollectionIDs,
        visible_widgets: [],
      },
      focus: selectedCollection ? { kind: 'collection', card: { id: selectedCollection.collection, name: selectedCollection.collection, kind: 'collection', generation: selectedCollection.generation } } : { kind: 'none' },
    })
  }, [graphCollectionIDs, publish, search.cluster, search.collection, search.edges, search.q, search.tag, selectedCollection])

  function submitSearch(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const form = new FormData(event.currentTarget)
    const entry = form.get('catalog-search')
    const value = typeof entry === 'string' ? entry.trim() : ''
    void navigate({ search: (previous) => ({ ...previous, q: value || undefined, collection: undefined, relationship: undefined }) })
  }

  function selectCollection(collection: string) {
    void navigate({ search: (previous) => ({ ...previous, collection, relationship: undefined }) })
  }

  function selectRelationship(relationship: Relationship) {
    const kind = relationshipClass(relationship.state)
    if (kind === 'revoked') return
    const endpoints = [relationship.definition.left.collection, relationship.definition.right.collection]
    const collection = search.collection && endpoints.includes(search.collection) ? search.collection : relationship.definition.left.collection
    void navigate({ search: (previous) => ({ ...previous, collection, relationship: relationship.id, edges: kind }) })
  }

  function retryDetails() {
    void Promise.all([selectedLookup.refetch(), details.refetch(), graphRelationshipsQuery.refetch()])
  }

  return (
    <div className="page catalog-page">
      <PageHeader eyebrow="Knowledge graph" title="Schema catalog" description="Explore published collections, field structure, notes, and authoritative relationships." actions={<Button variant="secondary" onClick={() => void catalog.refetch()}><RefreshCw size={16} />Refresh</Button>} />
      {!token ? <ConnectionCard /> : null}
      {token ? (
        <div className="catalog-controls">
          <form className="catalog-search" onSubmit={submitSearch} key={search.q ?? ''}>
            <Search size={16} /><input name="catalog-search" aria-label="Search collections" defaultValue={search.q ?? ''} placeholder="Search collections…" /><Button type="submit" variant="secondary">Search</Button>
          </form>
          <div className="tag-filters"><Filter size={14} /><TagPicker compact label="Filter collections by tags" options={tagOptions} values={selectedTags} onChange={(tags) => void navigate({ search: (previous) => ({ ...previous, tag: tags.length ? tags.join(',') : undefined, collection: undefined, relationship: undefined }) })} placeholder="Filter by tags…" />{selectedTags.length ? <button className="clear-tag-filters" onClick={() => void navigate({ search: (previous) => ({ ...previous, tag: undefined, collection: undefined, relationship: undefined }) })}>Clear</button> : null}</div>
        </div>
      ) : null}

      {token && catalog.isPending ? <LoadingState label="Loading collection graph" rows={5} /> : null}
      {token && catalog.isError ? <ErrorState {...presentError(catalog.error)} onRetry={() => void catalog.refetch()} /> : null}
      {token && catalog.data && collections.length === 0 ? <EmptyState title="No published collections" description="Adjust the search or write data through the ConstructDB API, then return when its schema is published." action={search.q || search.tag ? <Button variant="secondary" onClick={() => void navigate({ search: (previous) => ({ ...previous, q: undefined, tag: undefined }) })}>Clear filters</Button> : undefined} /> : null}
      {token && collections.length > 0 ? (
        <div className="catalog-grid">
          <section className="graph-stage" aria-label="Schema graph workspace">
            <div className="stage-toolbar">
              <span><span className="status-dot online" />{collections.length} published collections · {graphCollections.length} in view{graphRelationshipsQuery.isFetching || graphRelationshipsQuery.hasNextPage ? ' · loading edges' : ` · ${graphRelationships.length} visible edges`}</span>
              <div className="stage-toolbar-actions">
                <button className="cluster-control" aria-pressed={search.cluster === 'tag'} data-active={search.cluster === 'tag' || undefined} onClick={() => void navigate({ search: (previous) => ({ ...previous, cluster: search.cluster === 'tag' ? undefined : 'tag' }) })}><Boxes size={13} />Cluster by tag</button>
                <div aria-label="Relationship visibility">
                  {(['all', 'confirmed', 'unconfirmed'] as const).map((filter) => <button key={filter} aria-pressed={search.edges === filter} data-active={search.edges === filter || undefined} onClick={() => void navigate({ search: (previous) => ({ ...previous, edges: filter, relationship: undefined }) })}>{filter[0]!.toUpperCase() + filter.slice(1)}</button>)}
                </div>
              </div>
            </div>
            {relationshipError ? <ErrorState {...presentError(relationshipError)} onRetry={() => void graphRelationshipsQuery.refetch()} /> : (
              <>
                <SchemaGraph icons={icons} collections={graphCollections} relationships={graphRelationships} layoutRelationships={layoutRelationships} selected={search.collection} selectedRelationship={search.relationship} edgeFilter={search.edges} clusterByTag={search.cluster === 'tag'} onSelect={selectCollection} onSelectRelationship={selectRelationship} />
                <div className="mobile-catalog-list" aria-label="Collection list">{collections.map((collection) => <button key={collection.collection} aria-label={`Open ${collection.collection}`} data-collection={collection.collection} data-active={search.collection === collection.collection || undefined} onClick={() => selectCollection(collection.collection)}><span><strong>{collection.collection}</strong><small>{collection.tags?.join(' · ') || 'untagged'}</small></span><span>View →</span></button>)}</div>
              </>
            )}
            {catalog.hasNextPage ? <Button className="catalog-load-more" variant="secondary" onClick={() => void catalog.fetchNextPage()} disabled={catalog.isFetchingNextPage} aria-busy={catalog.isFetchingNextPage}><RefreshCw size={15} className={catalog.isFetchingNextPage ? 'busy-mark' : undefined} />Load more collections</Button> : null}
          </section>
          <aside className="details-pane" data-open={Boolean(search.collection) || undefined} aria-label="Collection details">
            <CatalogDetails icon={icons[search.collection ?? '']} key={`${search.collection}:${search.relationship ?? ''}`} token={token} collection={selectedCollection} tags={details.data?.tags} peerCollections={peerCollections} requestedCollection={search.collection} schema={details.data?.schema} fields={details.data?.fields?.fields} fieldsNextPath={details.data?.fields?.next_path} descriptions={details.data?.descriptions.descriptions} relationships={incidentRelationships} edgeFilter={search.edges} selectedRelationshipID={search.relationship} loading={detailsLoading} error={detailsError} onSelectRelationship={selectRelationship} onClose={() => void navigate({ search: (previous) => ({ ...previous, collection: undefined, relationship: undefined }) })} onRetry={retryDetails} />
          </aside>
        </div>
      ) : null}
    </div>
  )
}
