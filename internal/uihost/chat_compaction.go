package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"
)

// Frozen U14 budgets. These bound history, independently of fresh screen/skill budgets.
const chatTailMessages = 8
const chatHistoryBytes = 24 * 1024
const chatFoldBatch = 64
const chatStateWidgets = 128

// BindingRef is an immutable, tenant/thread-scoped reference to the original
// widget definition, query and result. Compaction never rewrites that authority.
type threadWidgetRef struct {
	WidgetID   string            `json:"widget_id"`
	ResultID   string            `json:"result_id"`
	Title      string            `json:"title"`
	Kind       string            `json:"kind"`
	BindingRef string            `json:"binding_ref"`
	Encoding   map[string]string `json:"encoding"`
	Columns    []widgetColumn    `json:"columns,omitempty"`
	RowCount   int               `json:"row_count"`
}
type threadReference struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}
type threadState struct {
	Version        string            `json:"version"`
	Messages       int               `json:"folded_messages"`
	IntentExcerpts []string          `json:"intent_excerpts"`
	References     []threadReference `json:"references"`
	Widgets        []threadWidgetRef `json:"widgets"`
	OmittedWidgets int               `json:"older_widgets_not_listed"`
}
type chatHistory struct {
	State          threadState        `json:"thread_state"`
	Tail           []map[string]any   `json:"recent_transcript"`
	Pending        []ChatConfirmation `json:"pending_confirmations"`
	PendingOmitted int                `json:"other_pending_confirmations"`
	Delayed        bool               `json:"compaction_delayed,omitempty"`
}

// Projection happens in PostgreSQL: no old result pages, traces or duplicate
// screen snapshots enter the fold process. Original transcript rows are untouched.
const compactMessageProjection = `id,role,content::text,
jsonb_build_object('selected_collection_id',ui_context->'selected_collection_id','focus',ui_context->'focus','mentions',ui_context->'mentions','in_view',jsonb_build_object('schema',ui_context->'in_view'->'schema','dashboard',ui_context->'in_view'->'dashboard'))::text,
COALESCE((SELECT jsonb_agg(jsonb_build_object('widget_id',w->'widget_id','result_id',w->'result_id','title',w->'title','kind',w->'component'->'kind','binding_ref',w->'widget_id','encoding',w->'component'->'encoding','columns',w->'data'->'columns','row_count',jsonb_array_length(CASE WHEN jsonb_typeof(w->'data'->'rows')='array' THEN w->'data'->'rows' ELSE '[]'::jsonb END))) FROM jsonb_array_elements(CASE WHEN jsonb_typeof(in_chat_widgets)='array' THEN in_chat_widgets ELSE '[]'::jsonb END) w),'[]'::jsonb)::text,
COALESCE((SELECT jsonb_agg(name) FROM (SELECT DISTINCT left(t->>'tool',128) AS name FROM jsonb_array_elements(CASE WHEN jsonb_typeof(tool_trace)='array' THEN tool_trace ELSE '[]'::jsonb END) t WHERE t->>'tool' IS NOT NULL LIMIT 8) names),'[]'::jsonb)::text,
COALESCE((SELECT jsonb_agg(jsonb_build_object('kind',CASE WHEN t->>'tool'='create_dashboard' THEN 'dashboard' ELSE 'dashboard_widget' END,'id',CASE WHEN t->>'tool'='create_dashboard' THEN t->'response'->'dashboard'->>'id' ELSE t->'response'->>'widget_id' END,'name',t->'response'->'dashboard'->>'name')) FROM jsonb_array_elements(CASE WHEN jsonb_typeof(tool_trace)='array' THEN tool_trace ELSE '[]'::jsonb END) t WHERE (t->>'tool'='create_dashboard' AND t->'response'->>'status'='created') OR (t->>'tool'='pin_widget' AND t->'response'->>'status'='pinned')),'[]'::jsonb)::text`

type foldMessage struct {
	ID        int64
	Role      string
	Content   json.RawMessage
	Context   json.RawMessage
	Widgets   []threadWidgetRef
	Tools     []string
	Artifacts []threadReference
}

func readFoldMessages(rows *sql.Rows) ([]foldMessage, error) {
	defer rows.Close()
	out := []foldMessage{}
	for rows.Next() {
		var m foldMessage
		var content, screen, widgets, toolNames, artifacts []byte
		if err := rows.Scan(&m.ID, &m.Role, &content, &screen, &widgets, &toolNames, &artifacts); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(toolNames, &m.Tools); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(artifacts, &m.Artifacts); err != nil {
			return nil, err
		}
		m.Content = content
		m.Context = screen
		if err := json.Unmarshal(widgets, &m.Widgets); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
func foldState(state threadState, messages []foldMessage) threadState {
	state.Version = "thread-state-v1"
	for _, m := range messages {
		state.Messages++
		if m.Role == "user" {
			var text string
			_ = json.Unmarshal(m.Content, &text)
			if text != "" {
				state.IntentExcerpts = append(state.IntentExcerpts, boundedText(text, 768))
				if len(state.IntentExcerpts) > 8 {
					state.IntentExcerpts = append(state.IntentExcerpts[:1], state.IntentExcerpts[len(state.IntentExcerpts)-7:]...)
				}
			}
		}
		var screen chatContext
		_ = json.Unmarshal(m.Context, &screen)
		add := func(kind, id, name string) {
			if id == "" {
				return
			}
			for i, r := range state.References {
				if r.Kind == kind && r.ID == id {
					state.References = append(state.References[:i], state.References[i+1:]...)
					break
				}
			}
			state.References = append(state.References, threadReference{kind, boundedText(id, 512), boundedText(name, 200)})
			if len(state.References) > 32 {
				state.References = state.References[1:]
			}
		}
		for _, ref := range m.Artifacts {
			add(ref.Kind, ref.ID, ref.Name)
		}
		add("collection", screen.SelectedCollectionID, "")
		if screen.InView.Schema != nil {
			add("collection", screen.InView.Schema.ID, screen.InView.Schema.Name)
		}
		if screen.InView.Dashboard != nil {
			add("dashboard", screen.InView.Dashboard.ID, screen.InView.Dashboard.Name)
		}
		if screen.Focus.Card != nil {
			add(screen.Focus.Kind, screen.Focus.Card.ID, screen.Focus.Card.Name)
		}
		for _, ref := range screen.Mentions {
			add(ref.Kind, ref.ID, ref.Name)
		}
		for _, w := range m.Widgets {
			for i, old := range state.Widgets {
				if old.WidgetID == w.WidgetID {
					state.Widgets = append(state.Widgets[:i], state.Widgets[i+1:]...)
					break
				}
			}
			state.Widgets = append(state.Widgets, w)
			if len(state.Widgets) > chatStateWidgets {
				state.Widgets = state.Widgets[1:]
				state.OmittedWidgets++
			}
		}
	}
	return state
}

// One finite atomic fold. A canceled transaction leaves both the checkpoint and
// its complete binding references unchanged. No model or provider call is used.
func (s *ChatStore) CompactThread(ctx context.Context, identity Identity, id string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owner string
	if err = tx.QueryRowContext(ctx, `SELECT owner_user_id FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, id).Scan(&owner); err != nil {
		return err
	}
	if owner != identity.UserID {
		return ErrChatNotFound
	}
	var state threadState
	var raw []byte
	var through int64
	err = tx.QueryRowContext(ctx, `SELECT state::text,compacted_through FROM ui.thread_state WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, id).Scan(&raw, &through)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if len(raw) > 0 {
		if err = json.Unmarshal(raw, &state); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+compactMessageProjection+` FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 AND id>$3 AND id < COALESCE((SELECT min(id) FROM (SELECT id FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 ORDER BY id DESC LIMIT $4) tail),0) ORDER BY id LIMIT $5`, identity.TenantID, id, through, chatTailMessages, chatFoldBatch)
	if err != nil {
		return err
	}
	messages, err := readFoldMessages(rows)
	if err != nil || len(messages) == 0 {
		return err
	}
	state = foldState(state, messages)
	raw, err = json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.thread_state(tenant_id,thread_id,state,compacted_through) VALUES($1,$2,$3,$4) ON CONFLICT(tenant_id,thread_id) DO UPDATE SET state=EXCLUDED.state,compacted_through=EXCLUDED.compacted_through,revision=ui.thread_state.revision+1`, identity.TenantID, id, string(raw), messages[len(messages)-1].ID); err != nil {
		return err
	}
	if err = recordUsageTx(ctx, tx, identity, id, "compaction", ChatUsage{Model: "host", Effort: "fast", AutoReason: "Deterministic context fold; no provider call"}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ChatStore) compactAfterTurn(ctx context.Context, identity Identity, id string) {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	// A failed optional fold cannot make a successfully committed turn disappear.
	_ = s.CompactThread(bounded, identity, id)
}
func (s *ChatStore) PromptHistory(ctx context.Context, identity Identity, id, question string) (chatHistory, error) {
	var out chatHistory
	thread, err := s.getThread(ctx, identity, id)
	if err != nil {
		return out, err
	}
	if !thread.CanEdit {
		return out, ErrChatNotFound
	}
	foldCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	out.Delayed = s.CompactThread(foldCtx, identity, id) != nil
	cancel()
	var raw []byte
	var through int64
	err = s.db.QueryRowContext(ctx, `SELECT state::text,compacted_through FROM ui.thread_state WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, id).Scan(&raw, &through)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if len(raw) > 0 {
		if err = json.Unmarshal(raw, &out.State); err != nil {
			return out, err
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+compactMessageProjection+` FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 ORDER BY id DESC LIMIT $3`, identity.TenantID, id, chatTailMessages)
	if err != nil {
		return out, err
	}
	tail, err := readFoldMessages(rows)
	if err != nil {
		return out, err
	}
	if len(tail) > 0 {
		var backlog bool
		err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 AND id>$3 AND id<$4)`, identity.TenantID, id, through, tail[len(tail)-1].ID).Scan(&backlog)
		if err != nil {
			return out, err
		}
		out.Delayed = out.Delayed || backlog
	}
	// Add recent widget identities without folding the raw tail into persisted state.
	for i := len(tail) - 1; i >= 0; i-- {
		m := tail[i]
		for _, w := range m.Widgets {
			out.State.Widgets = append(out.State.Widgets, w)
		}
	}
	out.Tail = make([]map[string]any, 0, len(tail))
	for i := len(tail) - 1; i >= 0; i-- {
		m := tail[i]
		var text string
		if m.Role == "user" {
			_ = json.Unmarshal(m.Content, &text)
		} else {
			var body struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal(m.Content, &body)
			text = body.Text
		}
		out.Tail = append(out.Tail, map[string]any{"role": m.Role, "content": boundedText(text, 1024), "tools": m.Tools})
	}
	// Never inject confirmation request bodies. Live status is read each turn.
	rows, err = s.db.QueryContext(ctx, `SELECT id,action,artifact_id,expected_revision,title,status FROM ui.chat_confirmations WHERE tenant_id=$1 AND thread_id=$2 AND owner_user_id=$3 AND status='pending' ORDER BY created_at,id LIMIT 33`, identity.TenantID, id, identity.UserID)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var c ChatConfirmation
		if err = rows.Scan(&c.ID, &c.Action, &c.ArtifactID, &c.ExpectedRevision, &c.Title, &c.Status); err != nil {
			rows.Close()
			return out, err
		}
		out.Pending = append(out.Pending, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	if len(out.Pending) > 32 {
		out.Pending = out.Pending[:32]
		out.PendingOmitted = 1
	}
	return boundChatHistory(out, question), nil
}

func boundChatHistory(history chatHistory, question string) chatHistory {
	// Prefer explicitly named/kind-matched widgets; otherwise newest first. Titles
	// are hints only: execution resolves the immutable binding in this same thread.
	words := strings.Fields(strings.ToLower(question))
	score := func(w threadWidgetRef) int {
		n := 0
		for _, word := range words {
			word = strings.Trim(word, ".,!?\"'")
			if len(word) > 2 && (word == w.Kind || strings.Contains(strings.ToLower(w.Title), word) || word == strings.ToLower(w.WidgetID)) {
				n++
			}
		}
		return n
	}
	sort.SliceStable(history.State.Widgets, func(i, j int) bool { return score(history.State.Widgets[i]) < score(history.State.Widgets[j]) })
	chosen := []threadWidgetRef{}
	seen := map[string]bool{}
	for i := len(history.State.Widgets) - 1; i >= 0; i-- {
		w := history.State.Widgets[i]
		if seen[w.WidgetID] {
			continue
		}
		seen[w.WidgetID] = true
		if len(chosen) < 16 {
			chosen = append(chosen, w)
		} else {
			history.State.OmittedWidgets++
		}
	}
	history.State.Widgets = chosen
	// Exact JSON bytes are a conservative token ceiling; no tokenizer guesses.
	for {
		raw, _ := json.Marshal(history)
		if len(raw) <= chatHistoryBytes {
			break
		}
		if n := len(history.State.Widgets); n > 0 {
			history.State.Widgets = history.State.Widgets[:n-1]
			history.State.OmittedWidgets++
			continue
		}
		if n := len(history.State.References); n > 0 {
			history.State.References = history.State.References[1:]
			continue
		}
		if n := len(history.State.IntentExcerpts); n > 0 {
			history.State.IntentExcerpts = history.State.IntentExcerpts[:n-1]
			continue
		}
		if n := len(history.Pending); n > 0 {
			history.Pending = history.Pending[:n-1]
			history.PendingOmitted++
			continue
		}
		if len(history.Tail) > 0 {
			history.Tail = history.Tail[1:]
			continue
		}
		break
	}
	return history
}

// Fetch just the named durable artifact. Prompt compaction is never binding authority.
func (s *ChatStore) FindWidget(ctx context.Context, identity Identity, id, widgetID, resultID string) (inChatWidget, error) {
	if _, err := s.getThread(ctx, identity, id); err != nil {
		return inChatWidget{}, err
	}
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT w::text FROM ui.chat_messages m CROSS JOIN LATERAL jsonb_array_elements(m.in_chat_widgets) WITH ORDINALITY AS x(w,n) WHERE m.tenant_id=$1 AND m.thread_id=$2 AND ($3='' OR w->>'widget_id'=$3) AND ($4='' OR w->>'result_id'=$4) ORDER BY m.id DESC,n DESC LIMIT 1`, identity.TenantID, id, widgetID, resultID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return inChatWidget{}, errWidgetResultNotFound
	}
	if err != nil {
		return inChatWidget{}, err
	}
	var widget inChatWidget
	err = json.Unmarshal(raw, &widget)
	return widget, err
}

// Only counts are exposed to the browser; model context remains server-owned.
type ChatContextSummary struct {
	FoldedMessages int `json:"folded_messages"`
}

func (s *ChatStore) ContextSummary(ctx context.Context, identity Identity, id string) *ChatContextSummary {
	var count int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE((state->>'folded_messages')::int,0) FROM ui.thread_state WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, id).Scan(&count)
	if err != nil || count == 0 {
		return nil
	}
	return &ChatContextSummary{count}
}

func (s *ChatStore) pendingAction(ctx context.Context, identity Identity, id string, action chatAction) (*ChatConfirmation, error) {
	kind := map[string]string{"approve_relationship": "relationship.approve", "revoke_relationship": "relationship.revoke", "delete_description": "description.delete"}[action.Action]
	if kind == "" {
		return nil, nil
	}
	var confirmationID string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM ui.chat_confirmations WHERE tenant_id=$1 AND thread_id=$2 AND owner_user_id=$3 AND action=$4 AND artifact_id=$5 AND status='pending' ORDER BY created_at LIMIT 1`, identity.TenantID, id, identity.UserID, kind, action.ArtifactID).Scan(&confirmationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c, err := s.GetConfirmation(ctx, identity, id, confirmationID)
	return &c, err
}
