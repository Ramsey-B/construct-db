import type { UiCommand, UiContext } from './api'

export type UiCommandDestination = {
  to: string
  search?: Record<string, string>
}

/**
 * Convert the small, closed UI-command contract into browser-owned navigation.
 * Commands never carry identity and arbitrary external URLs are ignored.
 */
export function commandDestination(command: UiCommand, context: UiContext): UiCommandDestination | undefined {
  if (command.kind === 'select_collection' && command.id) {
    return { to: '/catalog', search: { edges: context.edge_filter, collection: command.id } }
  }
  if (command.kind === 'set_edge_filter' && command.value) {
    return {
      to: '/catalog',
      search: {
        edges: command.value,
        ...(context.selected_collection_id ? { collection: context.selected_collection_id } : {}),
      },
    }
  }
  if (command.kind === 'navigate' && command.to?.startsWith('/') && !command.to.startsWith('//')) {
    return { to: command.to }
  }
  return undefined
}
