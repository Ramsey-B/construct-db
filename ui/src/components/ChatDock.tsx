import { syncDashboardDefinitions } from '../lib/dashboard-layout'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate, useRouterState } from '@tanstack/react-router'
import { ArrowUp, BarChart3, Bot, ChevronRight, CircleStop, Database, LoaderCircle, Paperclip, Plus, Pencil, Trash2, X } from 'lucide-react'
import { useEffect, useMemo, useRef, useState, type FormEvent, type PointerEvent } from 'react'
import { uploadAttachment, listAttachments, createThread, deleteThread, renameThread, forkThread, getThread, listModels, listThreads, resolveChatConfirmation, searchCollections, searchDashboardMentions, stopTurn, streamTurn, updateThreadOverrides, type ChatConfirmation, type ChatStep, type ChatEvent, type ChatThread, type ChatThreadDetail, type ChatActivity, type InChatWidget, type UiCard, type UiCommand, type UiContext } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'
import { commandDestination } from '../lib/ui-command'
import { useUiScreen } from '../lib/ui-context'
import { useKeyedState } from '../lib/use-keyed-state'
import { ChatProse, ChatWork, ChatMessageActions } from './ChatResponse'
import { ChatHistory } from './ChatHistory'
import { ChatAttachment } from './ChatAttachment'
import { SharingPanel } from './SharingPanel'
import { Button } from './Button'
import { ConfirmCard } from './ConfirmCard'
import { LoadingState } from './States'
import { WidgetRenderer } from './WidgetRenderer'

type LiveTurn = {
  user: string
  text: string
  phase?: string
  turnID?: string
  choices: Array<{ id?: string; label?: string; collection?: string; question?: string }>
  confirmation?: ChatConfirmation
  confirmations?: ChatConfirmation[]
  widgets: InChatWidget[]
  steps: ChatStep[]
  error?: string
}

function messageText(content: string | { text?: string }) {
  return typeof content === 'string' ? content : content.text ?? ''
}

function phaseLabel(phase?: string) {
  if (phase === 'tool') return 'Using ConstructDB tools'
  if (phase === 'reading') return 'Reading published metadata'
  if (phase === 'generating') return 'Generating grounded response'
  return 'Searching the current context'
}

function parseChoices(payload: unknown) {
  if (!payload || typeof payload !== 'object') return []
  const choices = (payload as { choices?: unknown }).choices
  if (!Array.isArray(choices)) return []
  return choices.filter((choice): choice is { id?: string; label?: string; collection?: string; question?: string } => Boolean(choice && typeof choice === 'object')).slice(0, 8)
}

function parseConfirmation(payload: unknown) {
  if (!payload || typeof payload !== 'object' || typeof (payload as { confirmation_id?: unknown }).confirmation_id !== 'string') return undefined
  return payload as ChatConfirmation
}

function parseWidget(payload: unknown) {
  if (!payload || typeof payload !== 'object') return undefined
  const candidate = payload as Partial<InChatWidget>
  if (candidate.version !== 'in-chat-widget-v1' || typeof candidate.widget_id !== 'string' || typeof candidate.result_id !== 'string' || !candidate.component || !candidate.data) return undefined
  return candidate as InChatWidget
}

export function ChatDock({ collapsed, onExpand, onCollapse, onResize }: { collapsed: boolean; onExpand: () => void; onCollapse: () => void; onResize: (width: number) => void }) {
  const { token } = useAuth()
  const queryClient = useQueryClient()
  const navigate = useNavigate()
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const { snapshot } = useUiScreen()
  const [activeThreadID, setActiveThreadID] = useState(() => sessionStorage.getItem('constructdb-active-thread') ?? '')
  const routeThreadID = useRouterState({ select: state => (state.location.search as { chat?: string }).chat ?? '' })
  const models = useQuery({ queryKey: ['ui-models', token], queryFn: () => listModels(token), enabled: token.length > 0, retry: false, refetchOnWindowFocus: true })
  const threads = useQuery({ queryKey: ['chat-threads', token], queryFn: () => listThreads(token), enabled: token.length > 0, retry: false, refetchInterval: 5000 })
  const selection = routeThreadID || activeThreadID
  const threadID = selection === 'new' ? '' : selection || threads.data?.threads[0]?.id || ''
  const draftKey = `${token}:${threadID || 'new'}`
  const selectedThread = useRef(threadID)
  useEffect(() => { selectedThread.current = threadID }, [threadID])
  const [threadAction, setThreadAction] = useState<'rename' | 'delete'>()
  const composerInput = useRef<HTMLTextAreaElement>(null)
  const transcript = useRef<HTMLDivElement>(null)
  const followOutput = useRef(true)
  const fileInput = useRef<HTMLInputElement>(null)
  const [draft, setDraft, moveDraft] = useKeyedState(draftKey, '')
  const [draftModel, setDraftModel, moveModel] = useKeyedState(draftKey, 'auto')
  const [draftEffort, setDraftEffort, moveEffort] = useKeyedState<ChatThread['effort_override']>(draftKey, 'auto')
  const [pendingFiles, setPendingFiles, moveFiles, setFilesAt] = useKeyedState<string[]>(draftKey, [])
  const [uploadError, setUploadError, , setUploadErrorAt] = useKeyedState(draftKey, '')
  const [uploading, setUploading] = useState(false)
  const [mentions, setMentions, moveMentions] = useKeyedState<UiCard[]>(draftKey, [])
  const [runs, setRuns] = useState<Record<string, { live?: LiveTurn | undefined; running: boolean; activity: ChatActivity }>>({})
  const currentRun = runs[draftKey]
  const live = currentRun?.live
  const remoteActivity = threads.data?.threads.find(item => item.id === threadID)?.activity
  const sending = currentRun?.running || remoteActivity?.status === 'running' || false
  const runningTurnID = live?.turnID ?? remoteActivity?.turn_id
  function updateLive(id: string, update: (current: LiveTurn | undefined) => LiveTurn | undefined) {
    setRuns(current => { const key = `${token}:${id || 'new'}`; const run = current[key]; return run ? { ...current, [key]: { ...run, live: update(run.live) } } : current })
  }
  function selectThread(id: string) {
    selectedThread.current = id === 'new' ? '' : id
    setThreadAction(undefined)
    void navigate({ to: '.', search: previous => ({ ...previous, edges: previous.edges ?? 'all', chat: id }) })
    setActiveThreadID(id)
    sessionStorage.setItem('constructdb-active-thread', id)
  }
  const historyThreads = (threads.data?.threads ?? []).map(item => {
    const local = runs[`${token}:${item.id}`]
    return local && (local.running || !item.activity || (local.activity.status === 'failed' && Date.parse(local.activity.since) >= Date.parse(item.activity.since))) ? { ...item, activity: local.activity } : item
  })
  const thread = useQuery({ queryKey: ['chat-thread', token, threadID], queryFn: () => getThread(token, threadID), enabled: token.length > 0 && Boolean(threadID), retry: false, refetchInterval: remoteActivity?.status === 'running' && !currentRun?.running ? 5000 : false })
  const attachments = useQuery({ queryKey: ['chat-attachments', token, threadID], queryFn: () => listAttachments(token, threadID), enabled: Boolean(token && threadID) && (!thread.data || thread.data.thread.access_role === 'owner'), retry: false })
  const mentionMatch = draft.match(/(?:^|\s)@([\w.-]*)$/)
  const mentionTerm = mentionMatch?.[1] ?? ''
  const mentionResults = useQuery({
    queryKey: ['chat-mentions', token, mentionTerm],
    queryFn: async () => {
      const [collections, dashboardCards] = await Promise.all([searchCollections(token, { text: mentionTerm || undefined, limit: 8 }), searchDashboardMentions(token, mentionTerm)])
      return { cards: [...collections.collections.map((collection) => ({ id: collection.collection, name: collection.collection, kind: 'collection', generation: collection.generation })), ...dashboardCards.cards].slice(0, 12) }
    },
    enabled: token.length > 0 && Boolean(mentionMatch),
    retry: false,
  })
  const usableModels = models.data?.models ?? []
	const model = thread.data?.thread.model_override ?? draftModel
	const effort = thread.data?.thread.effort_override ?? draftEffort
  const selectedModel = model === 'auto' ? usableModels.find((choice) => choice.is_default) ?? usableModels[0] : usableModels.find((choice) => choice.logical_id === model)
  const usage = thread.data?.usage
  const latestWidgetMessages = useMemo(() => {
    const latest = new Map<string, number>()
    for (const message of thread.data?.messages ?? []) {
      for (const widget of message.in_chat_widgets ?? []) latest.set(widget.widget_id, message.id)
    }
    return latest
  }, [thread.data?.messages])
  const lastWidget = useMemo(() => {
    const messages = thread.data?.messages ?? []
    for (let messageIndex = messages.length - 1; messageIndex >= 0; messageIndex -= 1) {
      const widgets = messages[messageIndex]?.in_chat_widgets ?? []
      if (widgets.length) return widgets[widgets.length - 1]
    }
    return undefined
  }, [thread.data?.messages])
  const context = useMemo<UiContext>(() => ({ ...snapshot, route: pathname, mentions, ...(lastWidget ? { last_in_chat_widget: { id: lastWidget.widget_id, name: lastWidget.title, kind: 'in_chat_widget' } } : {}) }), [lastWidget, mentions, pathname, snapshot])

  const create = useMutation({
    mutationFn: async (title: string) => {
      const created = await createThread(token, title)
      return draftModel === 'auto' && draftEffort === 'auto' ? created : updateThreadOverrides(token, created.id, created.revision, draftModel, draftEffort)
    },
    onSuccess: (created) => {
      const key = `${token}:${created.id}`
      moveDraft(key); moveModel(key); moveEffort(key); moveFiles(key); moveMentions(key)
      selectedThread.current = created.id
      setActiveThreadID(created.id)
      sessionStorage.setItem('constructdb-active-thread', created.id)
      void navigate({ to: '.', search: previous => ({ ...previous, edges: previous.edges ?? 'all', chat: created.id }) })
      void queryClient.invalidateQueries({ queryKey: ['chat-threads', token] })
    },
  })
  const manageThread = useMutation({
    mutationFn: async (title?: string) => { if (title === undefined) await deleteThread(token, threadID, thread.data!.thread.revision); else await renameThread(token, threadID, thread.data!.thread.revision, title) },
    onSuccess: async (_, title) => { if (title === undefined) selectThread('new'); setThreadAction(undefined); await Promise.all([queryClient.invalidateQueries({ queryKey: ['chat-threads', token] }), queryClient.invalidateQueries({ queryKey: ['chat-thread', token] })]) },
  })
  const confirmationMutation = useMutation({
    mutationFn: ({ confirmation, decision }: { confirmation: ChatConfirmation; decision: 'confirm' | 'reject' }) => resolveChatConfirmation(token, threadID, confirmation.confirmation_id, decision),
    onSuccess: async (_, variables) => {
      const invalidations = [queryClient.invalidateQueries({ queryKey: ['chat-thread', token, threadID] })]
      if (variables.decision === 'confirm' && variables.confirmation.action === 'collection.tags.clear') {
        invalidations.push(queryClient.invalidateQueries({ queryKey: ['collections', token] }), queryClient.invalidateQueries({ queryKey: ['collection-exact', token] }), queryClient.invalidateQueries({ queryKey: ['collection-details', token] }))
      }
      if (variables.decision === 'confirm' && ['description.delete', 'description.create'].includes(variables.confirmation.action)) {
        invalidations.push(queryClient.invalidateQueries({ queryKey: ['collection-details', token] }))
      }
      if (variables.decision === 'confirm' && ['relationship.approve', 'relationship.revoke', 'relationship.create_draft'].includes(variables.confirmation.action)) {
        invalidations.push(queryClient.invalidateQueries({ queryKey: ['relationships', token] }), queryClient.invalidateQueries({ queryKey: ['relationship-graph', token] }))
      }
      if (variables.decision === 'confirm' && variables.confirmation.action === 'memory.accept') invalidations.push(queryClient.invalidateQueries({ queryKey: ['memories', token] }))
      await Promise.all(invalidations)
    },
  })
  const fork = useMutation({
    mutationFn: () => forkThread(token, threadID),
    onSuccess: async (created) => {
      selectThread(created.id)
      await queryClient.invalidateQueries({ queryKey: ['chat-threads', token] })

    },
  })
	const overrides = useMutation({
		mutationFn: ({ current, nextModel, nextEffort }: { current: ChatThread; nextModel: string; nextEffort: ChatThread['effort_override'] }) => updateThreadOverrides(token, current.id, current.revision, nextModel, nextEffort),
		onSuccess: async (updated) => {
			queryClient.setQueryData(['chat-thread', token, updated.id], (current: ChatThreadDetail | undefined) => current ? { ...current, thread: updated } : current)
			await queryClient.invalidateQueries({ queryKey: ['chat-threads', token] })
		},
	})

  async function ensureThread(content: string) {
    if (threadID) return threadID
    const title = content.trim().slice(0, 72) || 'New chat'
    const created = await create.mutateAsync(title)
    return created.id
  }

  async function attachFiles(files: FileList | File[]) {
    if (files.length + pendingFiles.length > 4) { setUploadError('Attach up to four files per message.'); return }
    setUploading(true); setUploadError('')
    let id = threadID
    try {
      id = await ensureThread(draft || 'New chat')
      for (const file of Array.from(files)) {
        if (file.size > 8 * 1024 * 1024) throw new Error('Choose files smaller than 8 MB.')
        const uploaded = await uploadAttachment(token, id, file)
        setFilesAt(`${token}:${id}`, current => [...current, uploaded.id])
        await queryClient.invalidateQueries({ queryKey: ['chat-attachments', token, id] })
      }
    } catch (error) { setUploadErrorAt(`${token}:${id || 'new'}`, error instanceof Error ? error.message : 'Upload failed. Try again.') }
    finally { setUploading(false); if (fileInput.current) fileInput.current.value = '' }
  }

  async function applyCommand(command: UiCommand) {
    const destination = commandDestination(command, snapshot)
    if (destination) await navigate(destination)
  }

  function receiveEvent(id: string, event: ChatEvent) {
    updateLive(id, (current) => {
      if (!current) return current
      const next: LiveTurn = { ...current }
      if (event.turn_id) next.turnID = event.turn_id
      if (event.kind === 'phase' && event.phase) next.phase = event.phase
      if (event.kind === 'text_delta') next.text += event.text ?? ''
      if (event.kind === 'activity' && event.payload && typeof event.payload === 'object' && 'id' in event.payload && 'status' in event.payload) {
        const step = event.payload as ChatStep
        next.steps = current.steps.some(item => item.id === step.id) ? current.steps.map(item => item.id === step.id ? step : item) : [...current.steps, step]
      }
      if (event.kind === 'confirmation') {
        next.choices = parseChoices(event.payload)
        const confirmation = parseConfirmation(event.payload)
        if (confirmation) { next.confirmation = confirmation; next.confirmations = [...(next.confirmations ?? []).filter(item => item.confirmation_id !== confirmation.confirmation_id), confirmation] }
      }
      if (event.kind === 'widget') {
        const widget = parseWidget(event.payload)
        if (widget) next.widgets = current.widgets.some(item => item.widget_id === widget.widget_id) ? current.widgets.map(item => item.widget_id === widget.widget_id ? widget : item) : [...current.widgets, widget]
      }
      if (event.kind === 'error') next.error = event.error?.message ?? 'The turn failed closed.'
      return next
    })
    if (event.kind === 'ui_command' && event.command && selectedThread.current === id) void applyCommand(event.command)
  }

  async function send(contentOverride?: string) {
    const content = (contentOverride ?? draft).trim() || (pendingFiles.length ? 'Please review the attached files.' : '')
    if (!content || sending || uploading || overrides.isPending || !selectedModel || (thread.data?.thread.access_role !== undefined && thread.data.thread.access_role !== 'owner')) return
    followOutput.current = true
    setDraft(''); setPendingFiles([]); setMentions([])
    const initial = { live: { user: content, text: '', phase: 'searching', choices: [], widgets: [], steps: [] }, running: true, activity: { status: 'running' as const, since: new Date().toISOString() } }
    setRuns(current => ({ ...current, [draftKey]: initial }))
    let id = threadID
    try {
      id = await ensureThread(content)
      if (!threadID) setRuns(current => { const next = { ...current, [`${token}:${id}`]: current[draftKey] ?? initial }; delete next[draftKey]; return next })
      const mutationTools = new Set<string>()
      const layoutDashboards = new Set<string>()
		await streamTurn(token, id, { content, context, attachment_ids: pendingFiles }, (event) => {
        if ((event.kind === 'tool_started' || event.kind === 'tool_finished') && event.tool && ['put_tags', 'upsert_description', 'upsert_relationship', 'create_dashboard', 'pin_widget', 'update_dashboard_widget', 'remember_memory', 'forget_memory', 'create_skill', 'attach_skill', 'detach_skill'].includes(event.tool)) mutationTools.add(event.tool)
        if (event.kind === 'tool_finished' && event.tool === 'layout_dashboard_widget' && event.payload && typeof event.payload === 'object' && 'dashboard_id' in event.payload && typeof event.payload.dashboard_id === 'string' && 'status' in event.payload && event.payload.status === 'updated') layoutDashboards.add(event.payload.dashboard_id)
        receiveEvent(id, event)
      })
      // A completed stream has already been saved by the host. Retire its
      // transient copy before refetching so the durable transcript never
      // presents a duplicate answer or confirmation card.
      // The initial transcript request can still be in flight when a fast
      // stream finishes. Replace it with a fresh read before retiring the turn.
      await queryClient.cancelQueries({ queryKey: ['chat-thread', token, id] })
      queryClient.setQueryData(['chat-thread', token, id], await getThread(token, id))
      updateLive(id, current => current?.error ? current : undefined)
      const invalidations = [
        queryClient.invalidateQueries({ queryKey: ['chat-thread', token, id] }),
        queryClient.invalidateQueries({ queryKey: ['chat-threads', token] }),
      ]
      if (mutationTools.has('put_tags')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['collections', token] }), queryClient.invalidateQueries({ queryKey: ['collection-exact', token] }), queryClient.invalidateQueries({ queryKey: ['collection-details', token] }))
      if (mutationTools.has('upsert_description')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['collection-details', token] }))
      if (mutationTools.has('upsert_relationship')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['relationships', token] }), queryClient.invalidateQueries({ queryKey: ['relationship-graph', token] }))
      if (mutationTools.has('create_dashboard') || mutationTools.has('pin_widget') || mutationTools.has('update_dashboard_widget')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['dashboards', token] }), queryClient.invalidateQueries({ queryKey: ['dashboard', token] }))
      if (mutationTools.has('remember_memory') || mutationTools.has('forget_memory')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['memories', token] }))
      if (mutationTools.has('create_skill') || mutationTools.has('attach_skill') || mutationTools.has('detach_skill')) invalidations.push(queryClient.invalidateQueries({ queryKey: ['skills', token] }), queryClient.invalidateQueries({ queryKey: ['skill', token] }))
      for (const dashboardID of layoutDashboards) invalidations.push(syncDashboardDefinitions(queryClient, token, dashboardID))
      await Promise.all(invalidations)
    } catch (error) {
      const shown = presentError(error)
      updateLive(id, (current) => ({ user: current?.user ?? content, widgets: current?.widgets ?? [], steps: current?.steps ?? [], text: current?.text ?? '', choices: current?.choices ?? [], error: shown.reason }))
    } finally {
      setRuns(current => {
        const key = `${token}:${id || 'new'}`
        const run = current[key]
        return run ? { ...current, [key]: { ...run, running: false, activity: { status: run.live?.error ? 'failed' : 'waiting', since: new Date().toISOString(), needs_approval: run.live?.confirmation?.status === 'pending' } } } : current
      })
      void queryClient.invalidateQueries({ queryKey: ['chat-threads', token] })
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    void send()
  }

  function addMention(card: UiCard) {
    setDraft((value) => value.replace(/@([\w.-]*)$/, `@${card.name.replace(/\s+/g, '-')} `))
    setMentions((current) => current.some((item) => item.id === card.id && item.kind === card.kind) ? current : [...current, card])
  }

  function startResize(event: PointerEvent<HTMLButtonElement>) {
    event.currentTarget.setPointerCapture(event.pointerId)
    const startX = event.clientX
    const startWidth = event.currentTarget.parentElement?.getBoundingClientRect().width ?? 380
    function move(pointer: globalThis.PointerEvent) {
      onResize(Math.max(260, Math.min(800, startWidth + startX - pointer.clientX)))
    }
    function end() {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', end)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', end)
  }

  useEffect(() => {
    if (followOutput.current && transcript.current) transcript.current.scrollTop = transcript.current.scrollHeight
  }, [live, thread.data?.messages.length])
  useEffect(() => { followOutput.current = true }, [threadID])

  if (collapsed) {
    return <button className="chat-collapsed" onClick={onExpand} aria-label="Open agent"><Bot size={18} /><span>Agent</span><ChevronRight size={14} /></button>
  }
  const lookingAt = snapshot.in_view.dashboard?.name ?? snapshot.in_view.schema?.name ?? (snapshot.visible_node_ids.length ? `${snapshot.visible_node_ids.length} collections` : 'Workspace')
  const sharedReadOnly = thread.data?.thread.access_role !== undefined && thread.data.thread.access_role !== 'owner'
  return (
    <aside className="chat-dock" aria-label="ConstructDB agent">
      <button className="chat-resize-handle" aria-label="Resize agent" onPointerDown={startResize} />
      <button type="button" className="chat-collapse-handle" onClick={onCollapse} aria-label="Collapse agent" title="Collapse chat"><ChevronRight size={15} /></button>
      <header className="chat-header">
        <ChatHistory threads={historyThreads} selected={threadID} disabled={uploading || create.isPending} onSelect={selectThread} />
        <Button type="button" variant="ghost" size="icon" aria-label="New chat" disabled={uploading || create.isPending} onClick={() => selectThread('new')}><Plus size={16} /></Button>
        <Button type="button" variant="ghost" size="icon" aria-label="Rename chat" disabled={!threadID || sending || sharedReadOnly} onClick={() => setThreadAction('rename')}><Pencil size={13} /></Button>
        <Button type="button" variant="ghost" size="icon" aria-label="Delete chat" disabled={!threadID || sending || sharedReadOnly} onClick={() => setThreadAction('delete')}><Trash2 size={13} /></Button>
        {thread.data?.thread ? <SharingPanel artifactType="chat" artifactID={threadID} ownerUserID={thread.data.thread.owner_user_id} accessRole={thread.data.thread.access_role ?? 'owner'} /> : null}
      </header>
      {threadAction === 'rename' ? <form className="thread-rename" onSubmit={event => { event.preventDefault(); manageThread.mutate(new FormData(event.currentTarget).get('title') as string) }}><input aria-label="Chat title" name="title" required maxLength={200} defaultValue={thread.data?.thread.title} /><Button disabled={manageThread.isPending}>Save</Button><Button type="button" variant="ghost" onClick={() => setThreadAction(undefined)}>Cancel</Button></form> : null}
      {threadAction === 'delete' ? <ConfirmCard title="Delete chat?" description="Remove this chat and its transcript." confirmLabel="Delete chat" danger busy={manageThread.isPending} onConfirm={() => manageThread.mutate(undefined)} onCancel={() => setThreadAction(undefined)} /> : null}
      {manageThread.error || threads.error || thread.error ? <p role="alert" className="chat-error">{(manageThread.error ?? threads.error ?? thread.error)?.message}</p> : null}
      <div className="context-strip"><span>Looking at</span><strong>{lookingAt}</strong>{(thread.data?.skills ?? []).map((skill) => <span className="skill-chip" key={skill.id}>{skill.name}</span>)}{mentions.map((mention) => <span className="mention-chip" key={mention.id}>@{mention.name}</span>)}</div>
      {sharedReadOnly ? <div className="shared-chat-banner"><span>Read-only chat shared by {thread.data?.thread.owner_user_id}</span><Button variant="secondary" onClick={() => fork.mutate()} disabled={fork.isPending}>Continue this chat</Button></div> : null}
      {thread.data?.context_summary?.folded_messages ? <details className="chat-context-summary"><summary>Earlier context condensed</summary><p>The agent uses a compact record of earlier messages and saved chart references. Your full conversation is still below, and saved charts keep their original query bindings. Approvals still require your confirmation.</p></details> : null}
      <div className="chat-thread" ref={transcript} onScroll={event => { const box = event.currentTarget; followOutput.current = box.scrollHeight - box.scrollTop - box.clientHeight < 80 }} aria-live="polite" aria-relevant="additions">
        {attachments.data?.attachments.length ? <details className="chat-files"><summary>Files in this chat ({attachments.data.attachments.length})</summary><div className="attachment-list">{attachments.data.attachments.map(file => <ChatAttachment key={file.id} file={file} token={token} threadID={threadID} action={<button type="button" disabled={pendingFiles.includes(file.id) || pendingFiles.length >= 4} onClick={() => setPendingFiles(current => [...current, file.id])}>Attach</button>} />)}</div></details> : null}
        {!threadID && !live ? <div className="chat-welcome"><Bot size={24} /><h3>Explore your data</h3><p>Ask a question, investigate a pattern, or build a dashboard. I’ll show you what I’m doing along the way.</p><div>{["How many records are in this collection?", "Show this data as a table", "Build a dashboard with a count, a trend, and a table"].map(prompt => <Button key={prompt} variant="ghost" onClick={() => { setDraft(prompt); composerInput.current?.focus() }}>{prompt}<ArrowUp size={12} /></Button>)}</div></div> : null}
        {thread.isPending && threadID ? <LoadingState label="Loading transcript" rows={3} /> : null}
        {thread.data?.messages.map((message) => {
          const widgets = (message.in_chat_widgets ?? []).filter(widget => latestWidgetMessages.get(widget.widget_id) === message.id)
          const storedConfirmations = typeof message.content === 'object' ? message.content.confirmations ?? (message.content.confirmation ? [message.content.confirmation] : []) : []
          const confirmations = storedConfirmations.map(stored => thread.data.confirmations.find(item => item.confirmation_id === stored.confirmation_id) ?? stored)
          return <article className={`chat-message chat-message-${message.role}`} key={message.id}><div className="chat-author">{message.role === 'user' ? 'You' : <><Bot size={13} />ConstructDB</>}<time dateTime={message.created_at}>{new Date(message.created_at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })}</time></div>{typeof message.content === 'object' && message.content.steps ? <ChatWork steps={message.content.steps} /> : null}{message.role === 'user' ? <p>{messageText(message.content)}</p> : <ChatProse text={messageText(message.content)} />}<div className="attachment-list">{message.context?.attachment_ids?.map(id => { const file = attachments.data?.attachments.find(item => item.id === id); return file ? <ChatAttachment key={id} file={file} token={token} threadID={threadID} /> : <span key={id}>Attachment unavailable</span> })}</div>{widgets.map((widget) => <WidgetRenderer widget={widget} pin={{ threadID }} key={widget.widget_id} />)}{confirmations.map(confirmation => <div key={confirmation.confirmation_id}>{!sharedReadOnly && confirmation.status === 'pending' ? <ConfirmCard title={confirmation.title} description={confirmation.description} confirmLabel={confirmation.confirm_label} danger={confirmation.danger} busy={confirmationMutation.isPending} onCancel={() => confirmationMutation.mutate({ confirmation, decision: 'reject' })} onConfirm={() => confirmationMutation.mutate({ confirmation, decision: 'confirm' })} /> : null}{confirmationMutation.variables?.confirmation.confirmation_id === confirmation.confirmation_id && confirmationMutation.error ? <p className="chat-error" role="alert">{presentError(confirmationMutation.error).reason}</p> : null}{confirmation.status !== 'pending' ? <small className={`confirmation-status confirmation-status-${confirmation.status}`}>{confirmation.status === 'accepted' ? 'Confirmed and applied.' : 'Rejected; nothing was changed.'}</small> : null}</div>)}{!sharedReadOnly && typeof message.content === 'object' && message.content.choices?.length ? <div className="choice-chips">{message.content.choices.map((choice, index) => <button key={index} disabled={sending || uploading || overrides.isPending || !selectedModel} onClick={() => void send(choice.question ?? choice.collection ?? choice.label)}>{choice.label ?? choice.collection}</button>)}</div> : null}<ChatMessageActions text={messageText(message.content)} model={typeof message.content === 'object' ? message.content.model : undefined} onReuse={message.role === 'user' && !sharedReadOnly ? () => { setDraft(messageText(message.content)); composerInput.current?.focus() } : undefined} /></article>
        })}
        {live ? <>
          <article className="chat-message chat-message-user"><div className="chat-author">You</div><p>{live.user}</p></article>
          <article className="chat-message chat-message-assistant is-streaming"><div className="chat-author"><Bot size={13} />ConstructDB</div>{live.steps.length ? <ChatWork steps={live.steps} live={sending} /> : !live.text && !live.error ? <div className="chat-phase"><LoaderCircle className="busy-mark" size={14} />{phaseLabel(live.phase)}</div> : null}{live.text ? <ChatProse text={live.text} /> : null}{live.widgets.map(widget => <WidgetRenderer key={widget.widget_id} widget={widget} {...(threadID ? { pin: { threadID } } : {})} />)}{live.error ? <p className="chat-error">{live.error}</p> : null}{(live.confirmations ?? (live.confirmation ? [live.confirmation] : [])).map(confirmation => <ConfirmCard key={confirmation.confirmation_id} title={confirmation.title} description={confirmation.description} confirmLabel={confirmation.confirm_label} danger={confirmation.danger} busy busyLabel="Preparing review…" onCancel={() => undefined} onConfirm={() => undefined} />)}{live.choices.length ? <div className="choice-chips">{live.choices.map((choice, index) => { const label = choice.label ?? choice.collection ?? choice.id ?? `Choice ${index + 1}`; return <button key={`${label}-${index}`} disabled={sending || sharedReadOnly || uploading || overrides.isPending || !selectedModel} onClick={() => void send(choice.question ?? label)}>{label}</button> })}</div> : null}</article>
        </> : null}
      </div>
      <form className="composer-wrap" onSubmit={submit} onDragOver={event => event.preventDefault()} onDrop={event => { event.preventDefault(); if (!sharedReadOnly && !sending && !uploading) void attachFiles(event.dataTransfer.files) }}>
        <input ref={fileInput} className="sr-only" type="file" aria-label="Choose attachments" accept=".png,.jpg,.jpeg,.pdf,.txt,.md,.csv,.tsv,.json,.html,.htm,.log" multiple onChange={event => { if (event.target.files) void attachFiles(event.target.files) }} />
        <div className="attachment-list">{pendingFiles.map(id => { const file = attachments.data?.attachments.find(item => item.id === id); return file ? <ChatAttachment key={id} file={file} token={token} threadID={threadID} action={<button type="button" aria-label={`Remove attachment ${file.filename}`} onClick={() => setPendingFiles(current => current.filter(item => item !== id))}><X size={12} /></button>} /> : null })}</div>
        {pendingFiles.length && attachments.data?.model_context && !attachments.data.model_context.images && attachments.data.attachments.some(file => pendingFiles.includes(file.id) && file.mime.startsWith('image/')) ? <p className="muted">Image attached for preview. Image understanding is off for this workspace.</p> : null}
        {uploading ? <p role="status">Uploading attachment…</p> : null}
        {uploadError ? <p role="alert" className="chat-error">{uploadError}</p> : null}
        {mentionMatch ? <div className="mention-menu"><strong>Mention data or dashboards</strong>{mentionResults.data?.cards.map((card) => <button type="button" key={`${card.kind}-${card.id}`} onClick={() => addMention(card)}>{card.kind === 'collection' ? <Database size={13} /> : <BarChart3 size={13} />}{card.name}<span>{card.kind === 'collection' ? 'collection' : card.kind?.replace('_', ' ')}</span></button>)}</div> : null}
        {models.isSuccess && !usableModels.length ? <div className="model-unavailable" role="status">{models.data.unavailable_reason ?? 'No model connected. You can write a draft and attach files.'} <button type="button" onClick={() => void models.refetch()}>Check again</button></div> : null}
        <div className="composer"><textarea ref={composerInput} aria-label="Message the ConstructDB agent" placeholder={sharedReadOnly ? 'Continue this chat to send a message…' : 'Ask about your data, or build something…'} rows={3} value={draft} onChange={(event) => setDraft(event.target.value)} onPaste={event => { if (event.clipboardData.files.length) { event.preventDefault(); void attachFiles(event.clipboardData.files) } }} disabled={sharedReadOnly || sending} onKeyDown={(event) => { if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) { event.preventDefault(); void send() } }} /><div><Button type="button" variant="ghost" size="icon" aria-label="Attach file" title="Attach PNG, JPEG, PDF, text, CSV or JSON (up to 8 MB)" disabled={!token || sharedReadOnly || uploading || sending} onClick={() => fileInput.current?.click()}><Paperclip size={17} /></Button><select aria-label="Chat model" value={model} onChange={(event) => { if (thread.data?.thread) overrides.mutate({ current: thread.data.thread, nextModel: event.target.value, nextEffort: effort }); else if (!threadID) setDraftModel(event.target.value) }} disabled={sharedReadOnly || (Boolean(threadID) && !thread.data?.thread) || !usableModels.length || overrides.isPending || sending || uploading}><option value="auto">Auto · {usableModels.find((choice) => choice.is_default)?.label ?? 'No model'}</option>{usableModels.map((choice) => <option value={choice.logical_id} key={choice.logical_id}>{choice.label}</option>)}</select><select aria-label="Reasoning effort" value={effort} onChange={(event) => { if (thread.data?.thread) overrides.mutate({ current: thread.data.thread, nextModel: model, nextEffort: event.target.value as ChatThread['effort_override'] }); else if (!threadID) setDraftEffort(event.target.value as ChatThread['effort_override']) }} disabled={sharedReadOnly || (Boolean(threadID) && !thread.data?.thread) || overrides.isPending || sending || uploading}><option value="auto">Auto effort</option><option value="fast">Fast</option><option value="default">Default</option><option value="high">High</option></select>{sending && runningTurnID && threadID ? <Button type="button" size="icon" variant="secondary" aria-label="Stop response" onClick={() => void stopTurn(token, threadID, runningTurnID ?? '')}><CircleStop size={17} /></Button> : <Button size="icon" aria-label="Send message" disabled={sharedReadOnly || (!draft.trim() && !pendingFiles.length) || sending || uploading || overrides.isPending || !selectedModel}><ArrowUp size={17} /></Button>}</div></div>
        <p className={overrides.error ? 'chat-error' : undefined} role={overrides.error ? 'alert' : undefined}>{overrides.error ? presentError(overrides.error).reason : usage ? <span title="Provider-reported tokens for the chat agent, research workers and data planner. Providers may omit usage; unreported attempts are not estimated.">{usage.prompt_tokens + usage.completion_tokens} reported tokens in this thread</span> : 'Enter to send · Shift + Enter for a new line'}</p>
      </form>
    </aside>
  )
}
