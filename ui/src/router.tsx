import { createRootRoute, createRoute, createRouter, redirect } from '@tanstack/react-router'
import { AppShell } from './components/AppShell'
import { CatalogPage } from './routes/CatalogPage'
import { GalleryPage, MemoryPage, SettingsPage, SkillDetailPage, SkillsPage, UsagePage } from './routes/pages'
import { DashboardHomePage, DashboardPage, DashboardsPage } from './routes/DashboardPages'

export type CatalogSearch = {
  collection?: string | undefined
  edges: 'all' | 'confirmed' | 'unconfirmed'
  q?: string | undefined
  tag?: string | undefined
  relationship?: string | undefined
  cluster?: 'tag' | undefined
}

function cleanSearchValue(value: unknown) {
  return typeof value === 'string' && value.trim() ? value.trim() : undefined
}

const rootRoute = createRootRoute({ component: AppShell, validateSearch: (input: Record<string, unknown>): { chat?: string | undefined } => ({ chat: cleanSearchValue(input.chat) }) })
const catalogRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/catalog',
  component: CatalogPage,
  validateSearch: (input): CatalogSearch => ({
    collection: cleanSearchValue(input.collection),
    edges: input.edges === 'confirmed' || input.edges === 'unconfirmed' ? input.edges : 'all',
    q: cleanSearchValue(input.q),
    tag: cleanSearchValue(input.tag),
    relationship: cleanSearchValue(input.relationship),
    cluster: input.cluster === 'tag' ? 'tag' : undefined,
  }),
})
const indexRoute = createRoute({
  getParentRoute: () => rootRoute, path: '/', component: DashboardHomePage,
  validateSearch: (input: Record<string, unknown>): Partial<Record<'collection' | 'edges' | 'q' | 'tag' | 'relationship' | 'cluster', string | undefined>> => ({ collection: cleanSearchValue(input.collection), edges: cleanSearchValue(input.edges), q: cleanSearchValue(input.q), tag: cleanSearchValue(input.tag), relationship: cleanSearchValue(input.relationship), cluster: cleanSearchValue(input.cluster) }),
  beforeLoad: ({ search }) => {
    if (search.collection || search.edges || search.q || search.tag || search.relationship || search.cluster) return redirect({ to: '/catalog', search: { ...search, edges: search.edges === 'confirmed' || search.edges === 'unconfirmed' ? search.edges : 'all', cluster: search.cluster === 'tag' ? 'tag' : undefined } })
  },
})
const chatsRoute = createRoute({ getParentRoute: () => rootRoute, path: '/chats', beforeLoad: () => { return redirect({ to: '/', search: { chat: 'new' } }) } })
const chatRoute = createRoute({ getParentRoute: () => rootRoute, path: '/chats/$threadId', beforeLoad: ({ params }) => { return redirect({ to: '/', search: { chat: params.threadId } }) } })
const dashboardsRoute = createRoute({ getParentRoute: () => rootRoute, path: '/dashboards', component: DashboardsPage })
const dashboardRoute = createRoute({ getParentRoute: () => rootRoute, path: '/dashboards/$dashboardId', component: DashboardPage })
const skillsRoute = createRoute({ getParentRoute: () => rootRoute, path: '/skills', component: SkillsPage })
const skillRoute = createRoute({ getParentRoute: () => rootRoute, path: '/skills/$skillId', component: SkillDetailPage })
const memoryRoute = createRoute({ getParentRoute: () => rootRoute, path: '/memory', component: MemoryPage })
const settingsRoute = createRoute({ getParentRoute: () => rootRoute, path: '/settings/models', component: SettingsPage })
const usageRoute = createRoute({ getParentRoute: () => rootRoute, path: '/settings/usage', component: UsagePage })
const galleryRoute = createRoute({ getParentRoute: () => rootRoute, path: '/gallery', component: GalleryPage })

const routeTree = rootRoute.addChildren([indexRoute, catalogRoute, chatsRoute, chatRoute, dashboardsRoute, dashboardRoute, memoryRoute, skillsRoute, skillRoute, settingsRoute, usageRoute, galleryRoute])
export const router = createRouter({ routeTree, defaultPreload: 'intent' })

declare module '@tanstack/react-router' {
  interface Register { router: typeof router }
}
