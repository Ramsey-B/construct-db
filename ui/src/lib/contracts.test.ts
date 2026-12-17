import Ajv2020 from 'ajv/dist/2020'
import chatEventSchema from '../../../api/ui-v1/chat-event.schema.json'
import uiCommandSchema from '../../../api/ui-v1/ui-command.schema.json'
import uiContextSchema from '../../../api/ui-v1/ui-context.schema.json'

const ajv = new Ajv2020({ allErrors: true, strict: false })
ajv.addSchema(uiCommandSchema)
const validateContext = ajv.compile(uiContextSchema)
const validateCommand = ajv.getSchema('https://constructdb.local/schemas/ui-command-v1.json')
const validateEvent = ajv.compile(chatEventSchema)

const context = {
  version: 'ui-context-v1',
  route: '/',
  search: {},
  edge_filter: 'all',
  visible_node_ids: [],
  in_view: { visible_collection_ids: [], visible_widgets: [] },
  focus: { kind: 'none' },
}

describe('browser trust-boundary contracts', () => {
  it.each(['tenant_id', 'user_id', 'actor'])('rejects client-owned %s in UiContext', (field) => {
    expect(validateContext({ ...context, [field]: 'spoofed' })).toBe(false)
  })

  it('accepts the minimal closed UiContext', () => {
    expect(validateContext(context)).toBe(true)
  })

  it('accepts generation-bearing screen cards and one-turn mention cards', () => {
    expect(validateContext({
      ...context,
      selected_collection_id: 'endpoints',
      in_view: { visible_collection_ids: ['endpoints'], visible_widgets: [], schema: { id: 'endpoints', name: 'Endpoints', kind: 'collection', generation: 12 } },
      focus: { kind: 'collection', card: { id: 'endpoints', name: 'Endpoints', generation: 12 } },
      mentions: [{ id: 'software', name: 'Software', kind: 'collection', generation: 4 }],
    })).toBe(true)
  })

  it('rejects identity fields on UiCommands', () => {
    expect(validateCommand?.({ version: 'ui-command-v1', command_id: '1', kind: 'navigate', to: '/', actor: 'spoofed' })).toBe(false)
  })

  it('rejects identity fields on streamed events', () => {
    expect(validateEvent({ version: 'chat-event-v1', turn_id: 'turn-1', sequence: 0, kind: 'done', user_id: 'spoofed' })).toBe(false)
  })
})
