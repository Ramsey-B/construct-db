import { http, HttpResponse } from 'msw'
import { setupServer } from 'msw/node'

export const server = setupServer(
  http.get('/ui/session', () => HttpResponse.json({ tenant_id: 'test-tenant', user_id: 'test-user' })),
  http.post('/v2/collections/search', () =>
    HttpResponse.json({
      collections: [{ collection: 'devices', generation: 4, tags: ['intune'] }],
      coverage: 'published_schemas_only',
      freshness: 'unchecked',
    }),
  ),
)
