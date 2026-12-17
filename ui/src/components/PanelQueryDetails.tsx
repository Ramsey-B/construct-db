import type { InChatWidget } from '../lib/api'

export function PanelQueryDetails({ queries, source }: { queries: InChatWidget['query'][]; source: 'Preview' | 'Latest result' | 'Saved' }) {
  // Show query definitions only, never the full binding's snapshot tokens or results.
  const plans = queries.map(query => query.provenance.executed_queries ?? query.provenance.plan).filter(plan => plan != null)
  return <section className="panel-query-details" aria-label="Underlying query">
    <header><strong>Underlying query</strong><span>{source} · read-only</span></header>
    <p>{source === 'Preview' ? 'ConstructDB query used for this preview. Save the panel to keep it.' : source === 'Latest result' ? 'Query used for the latest result. Run query to inspect changes to your question.' : 'Saved ConstructDB query. Run query to inspect changes to your question.'}</p>
    {plans.length ? <pre tabIndex={0} aria-label="ConstructDB query JSON"><code>{JSON.stringify(plans.length === 1 ? plans[0] : plans, null, 2)}</code></pre> : <p>{queries.length ? 'No query plan was recorded for this panel. Run query to generate a preview.' : 'Run query to see the generated query here.'}</p>}
  </section>
}
