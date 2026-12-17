import { createContext, useContext, useMemo, useState, type ReactNode } from 'react'
import type { UiContext } from './api'

const emptyContext: UiContext = {
  version: 'ui-context-v1',
  route: '/',
  search: {},
  edge_filter: 'all',
  visible_node_ids: [],
  in_view: { visible_collection_ids: [], visible_widgets: [] },
  focus: { kind: 'none' },
}

type ScreenContextValue = {
  snapshot: UiContext
  publish: (snapshot: UiContext) => void
}

const ScreenContext = createContext<ScreenContextValue>({ snapshot: emptyContext, publish: () => undefined })

export function UiScreenProvider({ children }: { children: ReactNode }) {
  const [snapshot, publish] = useState<UiContext>(emptyContext)
  const value = useMemo(() => ({ snapshot, publish }), [snapshot])
  return <ScreenContext.Provider value={value}>{children}</ScreenContext.Provider>
}

export function useUiScreen() {
  return useContext(ScreenContext)
}
