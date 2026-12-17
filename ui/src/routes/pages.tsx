import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate, useParams } from '@tanstack/react-router'
import { BarChart3, BookOpen, Brain, Plus, ShieldCheck, Sparkles, Trash2 } from 'lucide-react'
import { useState } from 'react'
import { Button, IconButton } from '../components/Button'
import { Input, Select, Textarea } from '../components/FormControls'
import { ConfirmCard, Notice } from '../components/ConfirmCard'
import { PageHeader } from '../components/PageHeader'
import { SharingPanel } from '../components/SharingPanel'
import { EmptyState, ErrorState, LoadingState, WidgetFrame } from '../components/States'
import { attachSkill, createMemory, createSkill, deleteSkill, detachSkill, forgetMemory, getSkill, getUsage, listMemories, listModels, listSkills, listThreads, updateSkill, type Memory, type Skill, type SkillDefaults, type UsageSummary, type WidgetKind } from '../lib/api'
import { useAuth } from '../lib/auth'
import { presentError } from '../lib/errors'

export function SkillsPage() {
  const { token } = useAuth()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const skills = useQuery({ queryKey: ['skills', token], queryFn: () => listSkills(token), enabled: token.length > 0, retry: false })
  const create = useMutation({
    mutationFn: (input: ReturnType<typeof skillInputFromForm>) => createSkill(token, input),
    onSuccess: async (skill) => { await queryClient.invalidateQueries({ queryKey: ['skills', token] }); await navigate({ to: '/skills/$skillId', params: { skillId: skill.id } }) },
  })
  const error = skills.error ?? create.error
  return <div className="page skills-page"><PageHeader eyebrow="Agent instructions" title="Skills" description="Reusable markdown instructions attached to selected chats. Skills guide presentation and workflow but are never executable code or schema truth." />
    <form className="skill-form" onSubmit={(event) => { event.preventDefault(); const input = skillInputFromForm(new FormData(event.currentTarget)); if (input.name && input.body) create.mutate(input) }}>
      <label>Name<input name="name" required maxLength={200} placeholder="Single-count discipline" /></label>
      <label>Description<input name="description" maxLength={1024} placeholder="Operator display and confirmation preferences" /></label>
      <label className="skill-body-field">Markdown instructions<textarea name="body" required maxLength={32768} rows={7} placeholder="Prefer gauges for single counts. Always keep relationship approval behind explicit confirmation." /></label>
      <label>Default widget<select name="default_widget_kind" defaultValue=""><option value="">No default</option><option value="gauge">Gauge</option><option value="stat">Stat</option><option value="table">Table</option><option value="bar">Bar</option><option value="line">Line</option></select></label>
      <label>Default edge filter<select name="default_edge_filter" defaultValue=""><option value="">No default</option><option value="all">All</option><option value="confirmed">Confirmed</option><option value="unconfirmed">Unconfirmed</option></select></label>
      <Button disabled={!token || create.isPending}><Plus size={16} />Create skill</Button>
    </form>
    {error ? <ErrorState {...presentError(error)} onRetry={() => void skills.refetch()} /> : null}
    {skills.isPending && token ? <LoadingState label="Loading skills" rows={3} /> : null}
    {skills.data?.skills.length === 0 ? <EmptyState title="No custom skills" description="Create focused instructions, then attach them only to the chats that need them." /> : null}
    {skills.data?.skills.length ? <div className="skill-list">{skills.data.skills.map((skill) => <Link to="/skills/$skillId" params={{ skillId: skill.id }} key={skill.id}><span><BookOpen size={17} /></span><div><strong>{skill.name}</strong><small>{skill.description || 'Reusable chat instructions'} · revision {skill.revision}{skill.access_role && skill.access_role !== 'owner' ? ` · shared by ${skill.owner_user_id} (${skill.access_role})` : ''}</small></div></Link>)}</div> : null}
  </div>
}

function skillInputFromForm(data: FormData, toolAllowlist: string[] = []): { name: string; description: string; body: string; defaults: SkillDefaults } {
  const stringValue = (name: string) => { const value = data.get(name); return typeof value === 'string' ? value.trim() : '' }
  return {
    name: stringValue('name'), description: stringValue('description'), body: stringValue('body'),
    defaults: { tool_allowlist: toolAllowlist, default_widget_kind: stringValue('default_widget_kind') as WidgetKind | '', default_edge_filter: stringValue('default_edge_filter') as NonNullable<SkillDefaults['default_edge_filter']> },
  }
}

export function SkillDetailPage() {
  const { skillId } = useParams({ from: '/skills/$skillId' })
  const { token } = useAuth()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [deleting, setDeleting] = useState(false)
  const skill = useQuery({ queryKey: ['skill', token, skillId], queryFn: () => getSkill(token, skillId), enabled: token.length > 0, retry: false })
  const threads = useQuery({ queryKey: ['chat-threads', token], queryFn: () => listThreads(token), enabled: token.length > 0, retry: false })
  const update = useMutation({
    mutationFn: ({ current, input }: { current: Skill; input: ReturnType<typeof skillInputFromForm> }) => updateSkill(token, current, input),
    onSuccess: async () => { await Promise.all([queryClient.invalidateQueries({ queryKey: ['skill', token, skillId] }), queryClient.invalidateQueries({ queryKey: ['skills', token] }), queryClient.invalidateQueries({ queryKey: ['chat-thread', token] })]) },
  })
  const remove = useMutation({ mutationFn: (current: Skill) => deleteSkill(token, current.id, current.revision), onSuccess: async () => { await queryClient.invalidateQueries({ queryKey: ['skills', token] }); await navigate({ to: '/skills' }) } })
  const attachment = useMutation({
    mutationFn: ({ threadID, attached }: { threadID: string; attached: boolean }) => attached ? detachSkill(token, threadID, skillId) : attachSkill(token, threadID, skillId),
    onSuccess: async () => { await Promise.all([queryClient.invalidateQueries({ queryKey: ['skill', token, skillId] }), queryClient.invalidateQueries({ queryKey: ['chat-thread', token] })]) },
  })
  const current = skill.data?.skill
  const attachedThreadIDs = skill.data?.attached_thread_ids ?? []
  const error = skill.error ?? threads.error ?? update.error ?? remove.error ?? attachment.error
  return <div className="page skill-detail-page"><PageHeader eyebrow="Reusable agent instructions" title={current?.name ?? 'Skill'} description="Markdown is passed as bounded instruction text. It is never executed and cannot bypass ConstructDB validation or confirmations." actions={<><Button variant="ghost" onClick={() => void navigate({ to: '/skills' })}>Library</Button>{current ? <SharingPanel artifactType="skill" artifactID={current.id} ownerUserID={current.owner_user_id} accessRole={current.access_role ?? 'owner'} /> : null}{current?.can_edit !== false ? <Button variant="danger" onClick={() => setDeleting(true)}><Trash2 size={15} />Delete</Button> : null}</>} />
    {error ? <ErrorState {...presentError(error)} onRetry={() => void skill.refetch()} /> : null}
    {skill.isPending ? <LoadingState label="Loading skill" rows={4} /> : null}
    {current ? <form className="skill-form skill-editor" key={current.revision} onSubmit={(event) => { event.preventDefault(); update.mutate({ current, input: skillInputFromForm(new FormData(event.currentTarget), current.defaults.tool_allowlist) }) }}><fieldset disabled={current.can_edit === false}>
      <label>Name<input name="name" required maxLength={200} defaultValue={current.name} /></label>
      <label>Description<input name="description" maxLength={1024} defaultValue={current.description} /></label>
      <label className="skill-body-field">Markdown instructions<textarea name="body" required maxLength={32768} rows={14} defaultValue={current.body} /></label>
      <label>Default widget<select name="default_widget_kind" defaultValue={current.defaults.default_widget_kind ?? ''}><option value="">No default</option><option value="gauge">Gauge</option><option value="stat">Stat</option><option value="table">Table</option><option value="bar">Bar</option><option value="line">Line</option></select></label>
      <label>Default edge filter<select name="default_edge_filter" defaultValue={current.defaults.default_edge_filter ?? ''}><option value="">No default</option><option value="all">All</option><option value="confirmed">Confirmed</option><option value="unconfirmed">Unconfirmed</option></select></label>
      <Button disabled={update.isPending}>Save revision {current.revision + 1}</Button></fieldset>
    </form> : null}
    {current ? <section className="skill-attachments"><h2>Attached chats</h2><div>Only future turns receive this skill. Editing it updates every still-attached chat.</div>{threads.isPending ? <LoadingState label="Loading chats" rows={2} /> : null}{threads.data?.threads.filter((thread) => !thread.access_role || thread.access_role === 'owner').length === 0 ? <EmptyState title="No chats to attach" description="Start a chat, then return here to attach this skill." /> : null}{threads.data?.threads.filter((thread) => !thread.access_role || thread.access_role === 'owner').map((thread) => { const attached = attachedThreadIDs.includes(thread.id); return <article key={thread.id}><div><strong>{thread.title}</strong><small>{attached ? 'Attached' : 'Not attached'}</small></div><Button variant={attached ? 'secondary' : 'ghost'} disabled={attachment.isPending} onClick={() => attachment.mutate({ threadID: thread.id, attached })}>{attached ? 'Detach' : 'Attach'}</Button></article> })}</section> : null}
    {deleting && current ? <ConfirmCard title={`Delete “${current.name}”?`} description="The skill is removed from every chat. Existing transcript messages are unchanged." confirmLabel="Delete skill" danger busy={remove.isPending} onCancel={() => setDeleting(false)} onConfirm={() => remove.mutate(current)} /> : null}
  </div>
}

export function MemoryPage() {
  const { token } = useAuth()
  const queryClient = useQueryClient()
  const [forgetting, setForgetting] = useState<Memory>()
  const memories = useQuery({ queryKey: ['memories', token], queryFn: () => listMemories(token), enabled: token.length > 0, retry: false })
  const create = useMutation({
    mutationFn: ({ label, body }: { label: string; body: string }) => createMemory(token, body, label),
    onSuccess: async () => { await queryClient.invalidateQueries({ queryKey: ['memories', token] }) },
  })
  const forget = useMutation({
    mutationFn: (memory: Memory) => forgetMemory(token, memory.id),
    onSuccess: async () => { setForgetting(undefined); await queryClient.invalidateQueries({ queryKey: ['memories', token] }) },
  })
  const error = memories.error ?? create.error ?? forget.error
  return <div className="page memory-page"><PageHeader eyebrow="Personal agent context" title="Memory" description="Bounded user instructions carried between chats. They guide vocabulary and preferences but never become ConstructDB schema or relationship truth." />
    <form className="memory-form" onSubmit={(event) => { event.preventDefault(); const data = new FormData(event.currentTarget); const rawLabel = data.get('label'); const rawBody = data.get('body'); const label = typeof rawLabel === 'string' ? rawLabel.trim() : ''; const body = typeof rawBody === 'string' ? rawBody.trim() : ''; if (body) { create.mutate({ label, body }); event.currentTarget.reset() } }}>
      <label>Label<input name="label" maxLength={120} placeholder="Device collection" /></label>
      <label>What should the agent remember?<textarea name="body" required maxLength={1024} placeholder="Intune is the device collection." /></label>
      <Button disabled={!token || create.isPending}><Plus size={16} />Remember</Button>
    </form>
    {error ? <ErrorState {...presentError(error)} onRetry={() => void memories.refetch()} /> : null}
    {memories.isPending && token ? <LoadingState label="Loading memories" rows={3} /> : null}
    {memories.data?.memories.length === 0 ? <EmptyState title="Nothing remembered yet" description="Ask the agent to remember something, or add an explicit instruction here." /> : null}
    {memories.data?.memories.length ? <div className="memory-list">{memories.data.memories.map((memory) => <article key={memory.id}><span><Brain size={17} /></span><div><strong>{memory.label}</strong><div className="memory-body">{memory.body}</div><small>{memory.source === 'proposed' ? 'Accepted agent proposal' : 'Explicit memory'} · {new Date(memory.created_at).toLocaleString()}</small></div><Button size="icon" variant="ghost" aria-label={`Forget ${memory.label}`} onClick={() => setForgetting(memory)}><Trash2 size={14} /></Button></article>)}</div> : null}
    {forgetting ? <ConfirmCard title={`Forget “${forgetting.label}”?`} description="New turns will stop receiving this instruction. ConstructDB metadata is unchanged." confirmLabel="Forget" danger busy={forget.isPending} onCancel={() => setForgetting(undefined)} onConfirm={() => forget.mutate(forgetting)} /> : null}
  </div>
}

export function SettingsPage() {
  const { token } = useAuth()
  const models = useQuery({ queryKey: ['ui-models', token], queryFn: () => listModels(token), enabled: token.length > 0, retry: false })
  return <div className="page"><PageHeader eyebrow="Tenant policy" title="Models and providers" description="Only models currently advertised by the configured, credentialed provider appear in chat." />{models.isPending && token ? <LoadingState label="Discovering usable models" rows={2} /> : null}{models.isError ? <ErrorState {...presentError(models.error)} onRetry={() => void models.refetch()} /> : null}{models.data?.models.length === 0 ? <EmptyState title="No usable model discovered" description="Configure deployment credentials and a model that the provider currently advertises. Chat fails closed until one is available." action={<Button variant="secondary" onClick={() => void models.refetch()}><ShieldCheck size={16} />Refresh discovery</Button>} /> : null}{models.data?.models.length ? <div className="model-list">{models.data.models.map((model) => <article key={model.logical_id}><span><Sparkles size={16} /></span><div><strong>{model.label}</strong><small>{model.logical_id}</small></div>{model.is_default ? <em>Auto default</em> : null}</article>)}</div> : null}</div>
}

function UsageScope({ summary, title }: { summary: UsageSummary; title: string }) {
	const total = summary.totals.prompt_tokens + summary.totals.completion_tokens
	return <section className="usage-scope"><h2>{title}</h2><div className="usage-metrics"><article><span>Provider tokens</span><strong>{total.toLocaleString()}</strong><small>{summary.totals.prompt_tokens.toLocaleString()} input · {summary.totals.completion_tokens.toLocaleString()} output</small></article><article><span>Metered events</span><strong>{summary.totals.events.toLocaleString()}</strong><small>{summary.totals.provider_calls.toLocaleString()} provider calls</small></article></div><div className="usage-breakdown"><h3>Model and effort</h3>{summary.by_model_effort.length ? summary.by_model_effort.map((row) => <article key={`${row.model}-${row.effort}`}><div><strong>{row.model}</strong><small>{row.effort} · {row.provider_calls} provider calls</small></div><span>{(row.prompt_tokens + row.completion_tokens).toLocaleString()} tokens</span></article>) : <div className="usage-empty">No metered activity yet.</div>}</div>{summary.daily.length ? <div className="usage-breakdown"><h3>Daily by source</h3>{summary.daily.map((row) => <article key={`${row.day}-${row.source}`}><div><strong>{new Date(`${row.day}T12:00:00`).toLocaleDateString()} · {row.source}</strong><small>{row.events} events · {row.provider_calls} provider calls</small></div><span>{(row.prompt_tokens + row.completion_tokens).toLocaleString()} tokens</span></article>)}</div> : null}</section>
}

export function UsagePage() {
	const { token } = useAuth()
	const usage = useQuery({ queryKey: ['usage', token], queryFn: () => getUsage(token), enabled: token.length > 0, retry: false })
	return <div className="page usage-page"><PageHeader eyebrow="Observational metering" title="Usage" description="Exact event-backed token totals. These are visibility metrics, not billing caps." actions={<Button variant="secondary" onClick={() => void usage.refetch()}><BarChart3 size={16} />Refresh</Button>} />{usage.isPending && token ? <LoadingState label="Summing usage events" rows={3} /> : null}{usage.isError ? <ErrorState {...presentError(usage.error)} onRetry={() => void usage.refetch()} /> : null}{usage.data ? <><UsageScope summary={usage.data.user} title="Your usage" /><UsageScope summary={usage.data.tenant} title="Tenant usage" /></> : null}</div>
}

export function GalleryPage() {
  return (
    <div className="page gallery-page">
      <PageHeader eyebrow="UI kit · U0–U4" title="State gallery" description="The shared dark states, mutation confirmations and streaming chat phases every surface uses at desktop and phone widths." />
      <div className="gallery-grid">
        <WidgetFrame title="Loading" description="Shape-preserving skeleton"><LoadingState label="Loading gallery widget" rows={3} /></WidgetFrame>
        <WidgetFrame title="Empty" description="Successful request, zero items"><EmptyState title="Nothing pinned" description="Pin a bound chat widget to populate this dashboard." action={<Button variant="secondary">Ask a question</Button>} /></WidgetFrame>
        <WidgetFrame title="Error" description="One fail-closed visual language"><ErrorState title="Answer could not bind" reason="A line chart needs an ordered x column and numeric y column." onRetry={() => undefined} /></WidgetFrame>
        <WidgetFrame title="Populated" description="Shared frame in chat and dashboards"><div className="sample-stat"><span>Published schemas</span><strong>1,248</strong><small><Sparkles size={13} />Exact catalog metadata</small></div></WidgetFrame>
        <WidgetFrame title="Confirmation" description="Explicit destructive revision-CAS action"><div className="gallery-confirm"><ConfirmCard title="Revoke endpoints-owner?" description="The edge leaves the graph and remains as a revisioned tombstone." confirmLabel="Revoke" danger onCancel={() => undefined} onConfirm={() => undefined} /><Notice onClose={() => undefined}>Tags saved at revision 4.</Notice></div></WidgetFrame>
      </div>
      <WidgetFrame title="Controls" description="Shared buttons and form fields used in tables, panel editors and pin menus.">
      <section className="control-gallery" aria-label="Shared controls">
        <div className="control-gallery-actions">
          <Button>Primary action</Button><Button variant="secondary">Secondary action</Button><Button variant="ghost">Quiet action</Button><Button variant="danger">Remove</Button><Button disabled>Disabled</Button><IconButton aria-label="Add item"><Plus /></IconButton>
        </div>
        <div className="control-gallery-actions">
          <Button size="compact"><Plus />Compact action</Button><Button size="compact" variant="secondary">Secondary</Button><Button size="compact" variant="ghost" aria-pressed="true">Selected</Button><IconButton size="icon-compact" aria-label="Remove item"><Trash2 /></IconButton>
        </div>
        <div className="control-gallery-fields">
          <label>Text input<Input placeholder="Enter a value…" /></label>
          <label>Select<Select defaultValue="all"><option value="all">All records</option><option value="enabled">Enabled records</option></Select></label>
          <label>Compact input<Input controlSize="compact" placeholder="Filter value…" /></label>
          <label>Compact select<Select controlSize="compact"><option>equals</option><option>contains</option></Select></label>
          <label>Notes<Textarea rows={2} placeholder="Add context…" /></label>
          <label>Unavailable<Input disabled placeholder="Disabled input" /></label>
        </div>
      </section></WidgetFrame>
    </div>
  )
}
