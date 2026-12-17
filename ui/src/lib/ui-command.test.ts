import type { UiCommand, UiContext } from './api'
import { commandDestination } from './ui-command'

const context: UiContext = {
  version: 'ui-context-v1',
  route: '/',
  search: {},
  selected_collection_id: 'endpoints',
  edge_filter: 'confirmed',
  visible_node_ids: ['endpoints'],
  in_view: { visible_collection_ids: ['endpoints'], visible_widgets: [] },
  focus: { kind: 'none' },
}

function command(input: Partial<UiCommand>): UiCommand {
  return { version: 'ui-command-v1', command_id: 'command-1', kind: 'navigate', ...input }
}

describe('UI command application', () => {
  it('selects a collection without discarding the active edge filter', () => {
    expect(commandDestination(command({ kind: 'select_collection', id: 'software' }), context)).toEqual({
      to: '/catalog', search: { edges: 'confirmed', collection: 'software' },
    })
  })

  it('changes the edge filter without discarding the selected collection', () => {
    expect(commandDestination(command({ kind: 'set_edge_filter', value: 'unconfirmed' }), context)).toEqual({
      to: '/catalog', search: { edges: 'unconfirmed', collection: 'endpoints' },
    })
  })

  it('allows only application-relative navigation', () => {
    expect(commandDestination(command({ to: '/dashboards' }), context)).toEqual({ to: '/dashboards' })
    expect(commandDestination(command({ to: 'https://example.com' }), context)).toBeUndefined()
    expect(commandDestination(command({ to: '//example.com' }), context)).toBeUndefined()
  })

  it('ignores incomplete and non-navigation commands', () => {
    expect(commandDestination(command({ kind: 'select_collection' }), context)).toBeUndefined()
    expect(commandDestination(command({ kind: 'request_confirmation', id: 'confirmation-1' }), context)).toBeUndefined()
  })
})
