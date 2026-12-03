package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	mobileHistoryLimit     = 80
	mobileHistoryReadLimit = 128
	mobileHistoryReads     = 16
	mobileHistoryBytes     = 3 << 20
	mobileNoticeLimit      = 512
	mobileReplyBytes       = 512 << 10
)

var (
	errMobileHistoryIncomplete = errors.New("The conversation could not be read completely. Refresh and try again.")
	errMobileHistoryCursor     = errors.New("Reopen the session before loading older messages.")
)

type mobileLoadParams struct {
	SessionID         string `json:"sessionId"`
	EndpointID        string `json:"endpointId"`
	ProjectID         string `json:"projectId"`
	BeforeMessageID   string `json:"beforeMessageId"`
	Limit             *int   `json:"limit"`
	DiagnosticID      string `json:"diagnosticId"`
	ReadAccess        bool   `json:"readAccess"`
	IncludeTarget     bool   `json:"includeTarget"`
	IncludeCheckpoint bool   `json:"includeCheckpoint"`
}

type v4MobileAttach struct {
	SessionID string `json:"sessionId"`
	Cwd       string `json:"expectedCwd"`
	Mobile    bool   `json:"mobile"`
}

type v4MobileAttached struct {
	SessionID     string `json:"sessionId"`
	Cwd           string `json:"cwd"`
	DefaultBranch struct {
		ID       string  `json:"branchId"`
		Sequence *uint64 `json:"sequence"`
	} `json:"defaultBranch"`
}

type v4MobileTarget struct {
	SessionID string `json:"sessionId"`
	BranchID  string `json:"branchId"`
}

type v4MobileHistoryParams struct {
	v4MobileTarget
	Limit   int     `json:"limit"`
	Before  *uint64 `json:"before,omitempty"`
	After   *uint64 `json:"after,omitempty"`
	Through *uint64 `json:"through,omitempty"`
}

type v4MobilePage struct {
	Items      []v4MobileFact `json:"items"`
	Through    *uint64        `json:"through"`
	NextAfter  *uint64        `json:"nextAfter"`
	NextBefore *uint64        `json:"nextBefore"`
	Done       *bool          `json:"done"`
	Source     string         `json:"historySource"`
	Execution  string         `json:"execution"`
}

type v4MobileFact struct {
	ID           string               `json:"id"`
	Sequence     uint64               `json:"sequence"`
	Created      *uint64              `json:"createAt"`
	Kind         string               `json:"kind"`
	Text         []string             `json:"text"`
	SubmissionID string               `json:"submissionId"`
	RequestID    string               `json:"requestId"`
	Delta        string               `json:"delta"`
	TurnID       string               `json:"turnId"`
	Calls        []v4MobileCall       `json:"calls"`
	CallID       string               `json:"callId"`
	CallEventID  string               `json:"callEventId"`
	Dispatched   bool                 `json:"dispatched"`
	ToolResult   *v4MobileToolResult  `json:"result"`
	Results      []v4MobileToolResult `json:"results"`
}

type v4MobileNotice struct {
	v4MobileTarget
	Fact         v4MobileFact `json:"event"`
	approval     *v4MobileApprovalNotice
	questionOnly bool
}

type mobilePart struct {
	Type       string          `json:"type"`
	Text       *string         `json:"text,omitempty"`
	Thinking   *string         `json:"thinking,omitempty"`
	CallID     string          `json:"id,omitempty"`
	Name       string          `json:"name,omitempty"`
	Input      json.RawMessage `json:"input,omitempty"`
	ToolUseID  string          `json:"tool_use_id,omitempty"`
	Content    json.RawMessage `json:"content,omitempty"`
	Structured json.RawMessage `json:"structuredContent,omitempty"`
	IsError    *bool           `json:"is_error,omitempty"`
}

type mobileMessage struct {
	ID              string       `json:"messageId"`
	ClientMessageID string       `json:"clientMessageId,omitempty"`
	Role            string       `json:"role"`
	OrderKey        string       `json:"orderKey"`
	Created         string       `json:"createdAt"`
	Updated         string       `json:"updatedAt,omitempty"`
	Parts           []mobilePart `json:"parts"`
}

type mobileReadAccess struct {
	Mode   string `json:"mode"`
	Reason string `json:"reason"`
}

type mobileLoadReply struct {
	Messages        []mobileMessage    `json:"messages"`
	Session         *mobileSessionItem `json:"session,omitempty"`
	HasMore         bool               `json:"hasMore"`
	BeforeMessageID string             `json:"beforeMessageId,omitempty"`
	BranchID        string             `json:"branchId,omitempty"`
	Checkpoint      string             `json:"checkpoint,omitempty"`
	Access          *mobileReadAccess  `json:"access,omitempty"`
	Source          string             `json:"historySource,omitempty"`
	execution       string
}

// A window cursor belongs to this attachment and is fixed at the first read's head.
// Messages folded from a complete turn can remain in front of the returned window.
type mobileHistoryCursor struct {
	through *uint64
	before  *uint64
	done    bool
	older   []mobileMessage
	name    string
}

type mobileSubscription struct {
	v4MobileTarget
	cwd          string
	input        *mobileInputStore
	endpointID   string
	projectID    string
	history      mobileHistoryCursor
	lastSequence uint64
	lastID       string
	tools        map[mobileToolKey]mobileToolProgress
	toolBytes    int
	approvals    map[string]v4MobileApprovalRef
	questions    *mobileQuestionState
}

func readMobileLoad(raw json.RawMessage, older bool) (mobileLoadParams, int, error) {
	var params mobileLoadParams
	if err := readMobileParams(raw, &params); err != nil {
		return params, 0, err
	}
	if params.SessionID == "" || strings.TrimSpace(params.SessionID) != params.SessionID ||
		older != (params.BeforeMessageID != "") || older && (params.IncludeTarget || params.IncludeCheckpoint || params.DiagnosticID != "") {
		return params, 0, errMobileDirectoryParams
	}
	limit := mobileHistoryLimit
	if params.Limit != nil {
		if *params.Limit < 0 {
			return params, 0, errMobileDirectoryParams
		}
		if *params.Limit > 0 {
			limit = min(*params.Limit, mobileHistoryLimit)
		}
	}
	return params, limit, nil
}

func mobileMessageID(target v4MobileTarget, kind string, identity ...string) string {
	// Neither JSON separators nor HTML escaping have meaning in a wire identity.
	var buffer strings.Builder
	encode := json.NewEncoder(&buffer)
	encode.SetEscapeHTML(false)
	_ = encode.Encode(append([]string{target.SessionID, target.BranchID, kind}, identity...))
	return strings.TrimSuffix(buffer.String(), "\n")
}

func (event v4MobileFact) valid() bool {
	return event.ID != "" && event.Sequence > 0 && event.Sequence <= 9007199254740991 &&
		event.Created != nil && *event.Created <= 253402300799999
}

func (event v4MobileFact) row(target v4MobileTarget, role, identity string, parts []mobilePart) mobileMessage {
	return mobileMessage{
		ID: mobileMessageID(target, role, identity), Role: role, OrderKey: fmt.Sprintf("%016d", event.Sequence),
		Created: mobileDate(*event.Created), Updated: mobileDate(*event.Created), Parts: parts,
	}
}

func (event v4MobileFact) user(target v4MobileTarget) (mobileMessage, error) {
	if len(event.Text) == 0 {
		return mobileMessage{}, errMobileHistoryIncomplete
	}
	parts := make([]mobilePart, 0, len(event.Text))
	for _, text := range event.Text {
		parts = append(parts, mobilePart{Type: "text", Text: &text})
	}
	row := event.row(target, "user", event.ID, parts)
	row.ClientMessageID = event.SubmissionID
	return row, nil
}

func mobileHistoryRows(target v4MobileTarget, events []v4MobileFact) ([]mobileMessage, error) {
	rows := make([]mobileMessage, 0)
	assistants := make(map[string]int)
	calls := make(map[[2]string]bool)
	assistant := func(event v4MobileFact) *mobileMessage {
		index, exists := assistants[event.RequestID]
		if !exists {
			index = len(rows)
			assistants[event.RequestID] = index
			rows = append(rows, event.row(target, "assistant", event.RequestID, nil))
		}
		return &rows[index]
	}
	for _, event := range events {
		switch event.Kind {
		case "user":
			row, err := event.user(target)
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
		case "text", "thinking":
			if event.RequestID == "" {
				return nil, errMobileHistoryIncomplete
			}
			row := assistant(event)
			row.Updated = mobileDate(*event.Created)
			parts := row.Parts
			if len(parts) == 0 || parts[len(parts)-1].Type != event.Kind {
				value := event.Delta
				part := mobilePart{Type: event.Kind}
				if event.Kind == "text" {
					part.Text = &value
				} else {
					part.Thinking = &value
				}
				row.Parts = append(parts, part)
			} else if event.Kind == "text" {
				*parts[len(parts)-1].Text += event.Delta
			} else {
				*parts[len(parts)-1].Thinking += event.Delta
			}
		case "tool_calls":
			if event.RequestID == "" || len(event.Calls) == 0 {
				return nil, errMobileHistoryIncomplete
			}
			for _, call := range event.Calls {
				if !call.valid() {
					return nil, errMobileHistoryIncomplete
				}
				key := [2]string{event.RequestID, call.ID}
				if calls[key] {
					continue
				}
				row := assistant(event)
				row.Updated = mobileDate(*event.Created)
				row.Parts = append(row.Parts, mobilePart{Type: "tool_use", CallID: mobileToolID(target, event.RequestID, call.ID), Name: call.Name, Input: call.Input})
				calls[key] = true
			}
		case "tool_results":
			if event.RequestID == "" || len(event.Results) == 0 {
				return nil, errMobileHistoryIncomplete
			}
			parts := make([]mobilePart, 0, len(event.Results))
			for _, result := range event.Results {
				if !result.valid() {
					return nil, errMobileHistoryIncomplete
				}
				parts = append(parts, mobilePart{Type: "tool_result", ToolUseID: mobileToolID(target, event.RequestID, result.CallID), Content: result.Content, Structured: result.Structured, IsError: result.IsError})
			}
			row := event.row(target, "tool_result", event.ID, parts)
			row.ID = mobileMessageID(target, "result", event.ID)
			rows = append(rows, row)
		case "turn_start", "turn_end", "tool_start", "tool_completed":
		default:
			return nil, errMobileHistoryIncomplete
		}
	}
	return rows, nil
}

func (b *mobileBusiness) historyPage(ctx context.Context, target v4MobileTarget, cursor mobileHistoryCursor, limit int, seed *mobileSubscription) (mobileLoadReply, mobileHistoryCursor, error) {
	var events []v4MobileFact
	var rows []mobileMessage
	var source, execution string
	before := cursor.before
	done := cursor.done
	var size int
	for reads := 0; !done && len(rows)+len(cursor.older) <= limit; reads++ {
		if reads == mobileHistoryReads {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		var page v4MobilePage
		params := v4MobileHistoryParams{v4MobileTarget: target, Limit: mobileHistoryReadLimit, Before: before, Through: cursor.through}
		if err := b.call(ctx, "session.history.mobile", params, &page); err != nil {
			return mobileLoadReply{}, cursor, err
		}
		if page.Items == nil || page.Through == nil || page.NextAfter == nil || page.Done == nil ||
			*page.NextAfter != *page.Through || (cursor.through != nil && *cursor.through != *page.Through) ||
			(page.Source != "live_owner" && page.Source != "persisted") {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		if !*page.Done && (page.NextBefore == nil || *page.NextBefore == 0 || *page.NextBefore > *page.Through ||
			(before != nil && *page.NextBefore >= *before)) {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		var previous uint64
		for _, event := range page.Items {
			if !event.valid() || event.Sequence <= previous || event.Sequence > *page.Through ||
				(before != nil && event.Sequence >= *before) || (page.NextBefore != nil && event.Sequence < *page.NextBefore) {
				return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
			}
			previous = event.Sequence
			for _, text := range event.Text {
				size += len(text)
			}
			size += len(event.Delta) + 256
			for _, call := range event.Calls {
				size += len(call.Input) + len(call.Name)
			}
			for _, result := range event.Results {
				size += len(result.Content) + len(result.Structured)
			}
			if event.ToolResult != nil {
				size += len(event.ToolResult.Content) + len(event.ToolResult.Structured)
			}
		}
		if size > mobileHistoryBytes {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		if cursor.through == nil {
			if page.Execution != "idle" && page.Execution != "running" {
				return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
			}
			execution = page.Execution
			source = page.Source
		} else if source != "" && source != page.Source {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		cursor.through = page.Through
		done = *page.Done
		before = page.NextBefore
		events = slices.Concat(page.Items, events)
		// A complete turn starts a fresh set of model request identities. If native
		// paging cuts through a turn, never create its first row from that suffix.
		start := 0
		if !done {
			start = slices.IndexFunc(events, func(event v4MobileFact) bool { return event.Kind == "turn_start" })
			if start < 0 {
				continue
			}
		}
		projected, err := mobileHistoryRows(target, events[start:])
		if err != nil {
			return mobileLoadReply{}, cursor, err
		}
		b.projectInputIDs(target, projected)
		rows = projected
		if !done {
			cursor.before = &events[start].Sequence
		}
	}
	if seed != nil {
		for i := len(events) - 1; i >= 0; i-- {
			if events[i].Kind != "turn_start" {
				continue
			}
			for _, event := range events[i:] {
				if err := seed.toolFacts(event, nil); err != nil {
					return mobileLoadReply{}, cursor, err
				}
			}
			break
		}
	}
	rows = slices.Concat(rows, cursor.older)
	if rows == nil {
		rows = []mobileMessage{}
	}
	start := max(len(rows)-limit, 0)
	// Keep the most recent complete rows that fit one legacy encrypted frame.
	for bytes, i := 0, len(rows)-1; i >= start; i-- {
		encoded, err := json.Marshal(rows[i])
		if err != nil || len(encoded) > mobileReplyBytes {
			return mobileLoadReply{}, cursor, errMobileHistoryIncomplete
		}
		bytes += len(encoded) + 1
		if bytes > mobileReplyBytes {
			start = i + 1
			break
		}
	}
	cursor.done = done
	cursor.older = slices.Clone(rows[:start])
	cursor.name = ""
	reply := mobileLoadReply{Messages: rows[start:], HasMore: start > 0, Source: source, execution: execution}
	if reply.HasMore {
		cursor.name = reply.Messages[0].ID
		reply.BeforeMessageID = cursor.name
	}
	return reply, cursor, nil
}

func (b *mobileBusiness) projectInputIDs(target v4MobileTarget, rows []mobileMessage) {
	if b.input == nil {
		return
	}
	for i := range rows {
		if rows[i].ClientMessageID != "" {
			rows[i].ClientMessageID = b.input.projectedID(rows[i].ClientMessageID, target)
		}
	}
}

type mobileNotification struct {
	Version string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type mobileUserNotice struct {
	SessionID string        `json:"sessionId"`
	Message   mobileMessage `json:"message"`
}

type mobileDeltaNotice struct {
	SessionID string `json:"sessionId"`
	MessageID string `json:"messageId"`
	Delta     string `json:"delta"`
}

type mobileRunNotice struct {
	SessionID string `json:"sessionId"`
	RunID     string `json:"runId"`
}

func (b *mobileBusiness) load(ctx context.Context, raw json.RawMessage) (mobileLoadReply, error) {
	params, limit, err := readMobileLoad(raw, false)
	if err != nil {
		return mobileLoadReply{}, err
	}
	if params.IncludeTarget && b.input == nil {
		return mobileLoadReply{}, errMobileInputParams
	}
	if params.IncludeCheckpoint {
		if b.historyTokens == nil {
			return mobileLoadReply{}, errMobileDirectoryParams
		}
		if err := b.inputAuthorize(ctx); err != nil {
			return mobileLoadReply{}, errMobileHistoryAuthorization
		}
	}
	return b.loadSession(ctx, params, limit, b.features.questions)
}

func (b *mobileBusiness) loadSession(ctx context.Context, params mobileLoadParams, limit int, recoverQuestions bool) (mobileLoadReply, error) {
	page, err := b.directory.sessions(ctx, v4CatalogParams{
		mobileCatalogWindow: mobileCatalogWindow{Limit: 1},
		SessionIDs:          []string{params.SessionID}, WithACPSessions: true, WithAutomation: true,
	})
	if err != nil {
		return mobileLoadReply{}, err
	}
	if len(page.Sessions) != 1 || page.Sessions[0].ID != params.SessionID || page.NextCursor != "" {
		return mobileLoadReply{}, errMobileHistoryIncomplete
	}
	row := page.Sessions[0]
	worktrees, err := b.directory.worktreeView(ctx)
	if err != nil {
		return mobileLoadReply{}, err
	}
	summary, err := row.mobile(worktrees)
	if err != nil {
		return mobileLoadReply{}, err
	}
	projectHash := params.ProjectID
	if params.EndpointID != "" {
		projectHash = strings.TrimPrefix(projectHash, params.EndpointID+":")
	}
	catalogRoute := b.directory.workspace[projectHash] != "" ||
		(b.directory.groupWorktrees && validMobileWorkspaceHash(projectHash))
	if catalogRoute && projectHash != summary.RootHash &&
		(summary.Worktree == nil || summary.Worktree.ParentWorkspaceRootHash != projectHash) {
		return mobileLoadReply{}, errMobileDirectoryParams
	}
	b.attaching = params.SessionID
	defer func() { b.attaching = "" }()
	var attached v4MobileAttached
	if err := b.call(ctx, "session.attach", v4MobileAttach{SessionID: params.SessionID, Cwd: row.Cwd, Mobile: true}, &attached); err != nil {
		if !errors.Is(err, errMobileBackendRejected) && !errors.Is(err, errMobileBackendInvalidParams) {
			b.noticeErr = err
		}
		return mobileLoadReply{}, err
	}
	installed := false
	defer func() {
		if !installed {
			if b.active != nil && b.active.SessionID == params.SessionID {
				// The new attach replaced this subscription; its old stream cannot resume.
				b.active = nil
				b.noticeErr = errMobileHistoryIncomplete
			}
			if b.noticeErr == nil {
				if err := b.detach(ctx, params.SessionID); err != nil {
					b.noticeErr = err
				}
			}
		}
	}()
	if attached.SessionID != params.SessionID || attached.Cwd != row.Cwd || attached.DefaultBranch.ID == "" || attached.DefaultBranch.Sequence == nil {
		b.noticeErr = errMobileHistoryIncomplete
		return mobileLoadReply{}, b.noticeErr
	}
	// The new attachment sends its reply before any approval notices of its own.
	b.notices = slices.DeleteFunc(b.notices, func(notice v4MobileNotice) bool {
		return notice.approval != nil && notice.SessionID == params.SessionID
	})
	target := v4MobileTarget{SessionID: attached.SessionID, BranchID: attached.DefaultBranch.ID}
	candidate := &mobileSubscription{v4MobileTarget: target, cwd: attached.Cwd, input: b.input, endpointID: params.EndpointID, projectID: params.ProjectID}
	reply, cursor, err := b.historyPage(ctx, target, mobileHistoryCursor{}, limit, candidate)
	if err != nil {
		return mobileLoadReply{}, err
	}
	if *cursor.through < *attached.DefaultBranch.Sequence {
		return mobileLoadReply{}, errMobileHistoryIncomplete
	}
	if recoverQuestions {
		candidate.questions, err = b.readQuestions(ctx, target, *cursor.through)
		if err != nil {
			return mobileLoadReply{}, err
		}
	}
	if b.active != nil && b.active.SessionID != params.SessionID {
		if err := b.detach(ctx, b.active.SessionID); err != nil {
			b.noticeErr = err
			return mobileLoadReply{}, err
		}
	}
	candidate.history, candidate.lastSequence = cursor, *cursor.through
	b.active = candidate
	installed = true
	// The directory can change during attach or describe another branch. Initial
	// running state belongs to the established branch at the same head H.
	summary.Execution = reply.execution
	summary.PendingInteraction = false
	reply.Session = &summary
	if params.IncludeTarget || params.IncludeCheckpoint {
		reply.BranchID = target.BranchID
	}
	if params.IncludeCheckpoint {
		reply.Checkpoint = b.historyTokens.seal(mobileHistoryPosition{v4MobileTarget: target, After: *cursor.through})
	}
	if params.ReadAccess {
		reply.Access = &mobileReadAccess{Mode: "read_only", Reason: "access_unconfirmed"}
	} else {
		reply.Source = ""
	}
	return reply, nil
}

func (b *mobileBusiness) loadOlder(ctx context.Context, raw json.RawMessage) (mobileLoadReply, error) {
	params, limit, err := readMobileLoad(raw, true)
	if err != nil {
		return mobileLoadReply{}, err
	}
	active := b.active
	if active == nil || active.SessionID != params.SessionID || active.history.name != params.BeforeMessageID ||
		(params.EndpointID != "" && params.EndpointID != active.endpointID) ||
		(params.ProjectID != "" && params.ProjectID != active.projectID) {
		return mobileLoadReply{}, errMobileHistoryCursor
	}
	reply, cursor, err := b.historyPage(ctx, active.v4MobileTarget, active.history, limit, nil)
	if err != nil {
		return mobileLoadReply{}, err
	}
	active.history = cursor
	reply.Source = ""
	return reply, nil
}

func (b *mobileBusiness) detach(ctx context.Context, sessionID string) error {
	return b.call(ctx, "session.detach", struct {
		SessionID string `json:"sessionId"`
	}{sessionID}, &struct{}{})
}

func (b *mobileBusiness) bufferNotice(message mobileBackendMessage) error {
	var notice v4MobileNotice
	switch message.Method {
	case "session.mobile.event":
		if err := json.Unmarshal(message.Params, &notice); err != nil || notice.SessionID == "" || notice.BranchID == "" || !notice.Fact.valid() {
			return errMobileHistoryIncomplete
		}
	case "session.mobile.question":
		if !b.features.questions {
			return nil
		}
		var update struct {
			v4MobileTarget
			v4MobileQuestionBatch
			Kind        string `json:"kind"`
			CallEventID string `json:"callEventId"`
		}
		if json.Unmarshal(message.Params, &update) != nil || update.SessionID == "" || update.BranchID == "" ||
			update.EventID == "" || update.RequestID == "" || update.Sequence == 0 || update.Sequence > 9007199254740991 {
			return errMobileQuestionInventory
		}
		fact := v4MobileFact{ID: update.EventID, Sequence: update.Sequence, RequestID: update.RequestID}
		switch update.Kind {
		case "requested":
			if len(update.Calls) == 0 || update.CallEventID != "" {
				return errMobileQuestionInventory
			}
			fact.Kind, fact.Dispatched, fact.Calls = "tool_calls", true, update.Calls
		case "settled":
			if update.CallEventID == "" || len(update.Calls) != 0 {
				return errMobileQuestionInventory
			}
			fact.Kind, fact.CallEventID = "tool_results", update.CallEventID
		default:
			return errMobileQuestionInventory
		}
		notice = v4MobileNotice{v4MobileTarget: update.v4MobileTarget, Fact: fact, questionOnly: true}
	case "approval.request", "approval.resolved", "approval.cancelled":
		if !b.features.approvals {
			return nil
		}
		approval := v4MobileApprovalNotice{method: message.Method}
		if json.Unmarshal(message.Params, &approval) != nil || approval.SessionID == "" || approval.BranchID == "" || approval.RequestID == "" {
			return errMobileHistoryIncomplete
		}
		if approval.SessionID != b.attaching && (b.active == nil || approval.SessionID != b.active.SessionID) {
			return nil
		}
		notice = v4MobileNotice{v4MobileTarget: approval.v4MobileTarget, approval: &approval}
	default:
		return nil
	}
	if notice.approval == nil && notice.SessionID != b.attaching && (b.active == nil || notice.v4MobileTarget != b.active.v4MobileTarget) {
		return nil
	}
	b.noticeBytes += len(message.Params)
	if len(b.notices) >= mobileNoticeLimit || b.noticeBytes > mobileHistoryBytes {
		return errMobileHistoryIncomplete
	}
	b.notices = append(b.notices, notice)
	return nil
}

func (b *mobileBusiness) flushNotices(send func(mobileNotification) error) error {
	defer func() {
		b.notices = nil
		b.noticeBytes = 0
	}()
	if b.noticeErr != nil {
		return b.noticeErr
	}
	active := b.active
	if active == nil {
		return nil
	}
	if active.questions != nil && active.questions.replay {
		for _, notice := range b.notices {
			if notice.approval == nil && notice.v4MobileTarget == active.v4MobileTarget {
				if err := active.questionFacts(notice.Fact, nil); err != nil {
					return err
				}
			}
		}
		active.questions.replay = false
		for _, card := range active.questions.cards {
			if err := send(card.requested(active.SessionID)); err != nil {
				return err
			}
		}
	}
	for _, notice := range b.notices {
		if notice.approval != nil {
			if notice.SessionID == active.SessionID {
				if err := active.projectApproval(*notice.approval, send); err != nil {
					return err
				}
			}
			continue
		}
		if notice.v4MobileTarget != active.v4MobileTarget {
			continue
		}
		event := notice.Fact
		if active.questions != nil {
			if err := active.questionFacts(event, send); err != nil {
				return err
			}
		}
		if notice.questionOnly {
			continue
		}
		if event.Sequence <= *active.history.through || (event.Sequence == active.lastSequence && event.ID == active.lastID) {
			continue
		}
		if event.Sequence <= active.lastSequence {
			return errMobileHistoryIncomplete
		}
		if err := active.toolFacts(event, send); err != nil {
			return err
		}
		notification, err := active.project(event)
		if err != nil {
			return err
		}
		if notification != nil {
			if err := send(*notification); err != nil {
				return err
			}
		}
		active.lastID, active.lastSequence = event.ID, event.Sequence
	}
	return nil
}

func (active *mobileSubscription) project(event v4MobileFact) (*mobileNotification, error) {
	var method string
	var params any
	switch event.Kind {
	case "user":
		message, err := event.user(active.v4MobileTarget)
		if err != nil {
			return nil, err
		}
		if active.input != nil && message.ClientMessageID != "" {
			message.ClientMessageID = active.input.projectedID(message.ClientMessageID, active.v4MobileTarget)
		}
		method, params = "event/message:user", mobileUserNotice{active.SessionID, message}
	case "text":
		if event.RequestID == "" {
			return nil, errMobileHistoryIncomplete
		}
		method, params = "event/text:delta", mobileDeltaNotice{
			active.SessionID, mobileMessageID(active.v4MobileTarget, "assistant", event.RequestID), event.Delta,
		}
	case "thinking":
		// The legacy phone stores this preview by Session. Let authoritative
		// history place it under its request instead of guessing a live owner.
		return nil, nil
	case "turn_start", "turn_end":
		if event.TurnID == "" {
			return nil, errMobileHistoryIncomplete
		}
		method = "event/run:started"
		if event.Kind == "turn_end" {
			method = "event/run:ended"
		}
		params = mobileRunNotice{active.SessionID, mobileMessageID(active.v4MobileTarget, "run", event.TurnID)}
	case "tool_calls", "tool_start", "tool_completed", "tool_results":
		return nil, nil
	default:
		return nil, errMobileHistoryIncomplete
	}
	return &mobileNotification{"2.0", method, params}, nil
}
