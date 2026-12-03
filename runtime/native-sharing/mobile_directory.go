package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	mobileCatalogLimit       = 200
	mobileCatalogCursorLimit = 64
	mobileCatalogCursorTTL   = 10 * time.Minute
)

type mobileReadRPC func(ctx context.Context, method string, params, result any) error

type mobileDirectory struct {
	call           mobileReadRPC
	workspace      map[string]string
	cursors        map[string]mobileCatalogCursor
	cursorOrder    []string
	groupWorktrees bool
	mergeCatalog   bool
	worktrees      *mobileWorktreeIndex
}

// Native catalog cursors can encode paths and other owner-only state. A token
// identifies an entry on this authenticated connection and in this query only.
type mobileCatalogScope struct {
	workspace            bool
	rootHash             string
	excludeACP           bool
	includeACPVisibility bool
	limit                int
}

type mobileCatalogCursor struct {
	native        string
	scope         mobileCatalogScope
	expires       time.Time
	worktrees     *mobileWorktreeIndex
	workspaceRows []mobileWorkspaceItem
}

func (d *mobileDirectory) cursor(token string, scope mobileCatalogScope) (mobileCatalogCursor, error) {
	if token == "" {
		return mobileCatalogCursor{}, nil
	}
	cursor, known := d.cursors[token]
	if !known || cursor.scope != scope || !time.Now().Before(cursor.expires) ||
		(cursor.worktrees != nil && cursor.worktrees != d.worktrees) {
		return mobileCatalogCursor{}, errMobileDirectoryParams
	}
	return cursor, nil
}

func (d *mobileDirectory) continuationError(token string, err error) error {
	if token == "" || !errors.Is(err, errMobileBackendInvalidParams) {
		return err
	}
	delete(d.cursors, token)
	// The stale token's position can age out of cursorOrder with the other entries.
	return errMobileDirectoryParams
}

func (d *mobileDirectory) mobileCursor(cursor mobileCatalogCursor) string {
	if cursor.native == "" && len(cursor.workspaceRows) == 0 {
		return ""
	}
	if d.cursors == nil {
		d.cursors = make(map[string]mobileCatalogCursor)
	}
	if len(d.cursorOrder) == mobileCatalogCursorLimit {
		delete(d.cursors, d.cursorOrder[0])
		d.cursorOrder = d.cursorOrder[1:]
	}
	token := rand.Text()
	cursor.expires = time.Now().Add(mobileCatalogCursorTTL)
	d.cursors[token] = cursor
	d.cursorOrder = append(d.cursorOrder, token)
	return token
}

type mobileWorkspaceListParams struct {
	ExcludeACP                   bool   `json:"excludeAcp"`
	IncludeACPVisibility         bool   `json:"includeAcpVisibility"`
	IncludeCreationTargets       bool   `json:"includeCreationTargets"`
	IncludeTerminalSessions      bool   `json:"includeTerminalSessions"`
	IncludeDirectoryAvailability bool   `json:"includeDirectoryAvailability"`
	IncludeWorkspaceRootPath     bool   `json:"includeWorkspaceRootPath"`
	Cursor                       string `json:"cursor"`
	Limit                        *int   `json:"limit"`
}

type v4WorkspacePage struct {
	Workspaces []v4Workspace `json:"workspaces"`
	NextCursor string        `json:"nextCursor"`
}

type v4Workspace struct {
	Cwd                string `json:"cwd"`
	NonACPSessionCount *int   `json:"nonAcpSessionCount"`
}

type mobileCatalogWindow struct {
	Limit  int    `json:"limit"`
	Cursor string `json:"cursor,omitempty"`
}

type mobileWorkspaceItem struct {
	ID        string `json:"workspaceId"`
	RootHash  string `json:"workspaceRootHash"`
	RootLabel string `json:"workspaceRootLabel"`
	ACPHidden *bool  `json:"visibleWhenAcpHidden,omitempty"`
}

type mobileWorkspaceList struct {
	Workspaces []mobileWorkspaceItem `json:"workspaces"`
	HasMore    *bool                 `json:"hasMore,omitempty"`
	NextCursor string                `json:"nextCursor,omitempty"`
}

type mobileSessionListParams struct {
	ExcludeACP *bool           `json:"excludeAcp"`
	RootHash   json.RawMessage `json:"workspaceRootHash"`
	Cursor     string          `json:"cursor"`
	Limit      *int            `json:"limit"`
}

type v4CatalogParams struct {
	mobileCatalogWindow
	Cwd             v4CatalogCwds `json:"cwd,omitempty"`
	SessionIDs      []string      `json:"sessionIds,omitempty"`
	WithACPSessions bool          `json:"withAcpSessions"`
	WithAutomation  bool          `json:"withAutomationSessions"`
}

type v4CatalogCwds []string

func (cwd v4CatalogCwds) MarshalJSON() ([]byte, error) {
	if len(cwd) == 1 {
		return json.Marshal(cwd[0])
	}
	return json.Marshal([]string(cwd))
}

type v4CatalogPage struct {
	Sessions   []v4CatalogRow `json:"sessions"`
	NextCursor string         `json:"nextCursor"`
}

type v4CatalogRow struct {
	ID        string  `json:"sessionId"`
	Cwd       string  `json:"cwd"`
	SourceCwd string  `json:"sourceCwd"`
	Title     string  `json:"title"`
	Created   *uint64 `json:"createdAt"`
	Updated   *uint64 `json:"updatedAt"`
	Closed    *bool   `json:"closed"`
	Running   *bool   `json:"running"`
	Approvals *int    `json:"pendingApprovalCount"`
	Questions *int    `json:"pendingQuestionCount"`
	Origin    string  `json:"origin"`
	Preview   string  `json:"preview"`
}

type mobileSessionList struct {
	Sessions   []mobileSessionItem `json:"sessions"`
	HasMore    *bool               `json:"hasMore,omitempty"`
	NextCursor string              `json:"nextCursor,omitempty"`
}

type mobileSessionItem struct {
	ID                 string                 `json:"id"`
	Title              string                 `json:"title"`
	Created            string                 `json:"createdAt"`
	Updated            string                 `json:"updatedAt"`
	Activity           string                 `json:"activityAt"`
	Lifecycle          string                 `json:"lifecycle"`
	Execution          string                 `json:"executionStatus"`
	PendingInteraction bool                   `json:"pendingInteraction,omitempty"`
	RootHash           string                 `json:"workspaceRootHash"`
	RootLabel          string                 `json:"rootLabel"`
	ProjectLabel       string                 `json:"projectLabel,omitempty"`
	Worktree           *mobileSessionWorktree `json:"worktree,omitempty"`
	Source             string                 `json:"source,omitempty"`
	Preview            string                 `json:"preview,omitempty"`
}

func (d *mobileDirectory) workspaceList(ctx context.Context, raw json.RawMessage) (mobileWorkspaceList, error) {
	var params mobileWorkspaceListParams
	if err := readMobileParams(raw, &params); err != nil {
		return mobileWorkspaceList{}, err
	}
	window, err := mobileListWindow(params.Limit, params.Cursor)
	if err != nil {
		return mobileWorkspaceList{}, err
	}
	scope := mobileCatalogScope{workspace: true, excludeACP: params.ExcludeACP, includeACPVisibility: params.IncludeACPVisibility, limit: window.Limit}
	cursor, err := d.cursor(params.Cursor, scope)
	if err != nil {
		return mobileWorkspaceList{}, err
	}
	paged := params.Limit != nil || params.Cursor != "" || d.mergeCatalog
	if d.groupWorktrees {
		return d.groupedWorkspaceList(ctx, params, scope, cursor, paged)
	}
	window.Cursor = cursor.native
	page, err := d.workspaces(ctx, window)
	if err != nil {
		return mobileWorkspaceList{}, d.continuationError(params.Cursor, err)
	}
	if page.NextCursor != "" && !paged {
		return mobileWorkspaceList{}, errMobileDirectoryIncomplete
	}
	output := mobileWorkspaceList{
		Workspaces: make([]mobileWorkspaceItem, 0, len(page.Workspaces)),
		NextCursor: d.mobileCursor(mobileCatalogCursor{native: page.NextCursor, scope: scope}),
	}
	if paged {
		hasMore := page.NextCursor != ""
		output.HasMore = &hasMore
	}
	for _, item := range page.Workspaces {
		visibleWhenACPHidden := *item.NonACPSessionCount > 0
		if params.ExcludeACP && !visibleWhenACPHidden {
			continue
		}
		key, label := mobileWorkspaceIdentity(item.Cwd)
		record := mobileWorkspaceItem{ID: key, RootHash: key, RootLabel: label}
		if params.IncludeACPVisibility {
			record.ACPHidden = &visibleWhenACPHidden
		}
		output.Workspaces = append(output.Workspaces, record)
	}
	return output, nil
}

func (d *mobileDirectory) workspaces(ctx context.Context, window mobileCatalogWindow) (v4WorkspacePage, error) {
	page, err := d.readWorkspaces(ctx, window)
	if err != nil {
		return v4WorkspacePage{}, err
	}
	if d.workspace == nil || (window.Cursor == "" && page.NextCursor == "" && !d.groupWorktrees) {
		d.workspace = make(map[string]string, len(page.Workspaces))
	}
	for _, item := range page.Workspaces {
		key, _ := mobileWorkspaceIdentity(item.Cwd)
		d.workspace[key] = item.Cwd
	}
	return page, nil
}

func (d *mobileDirectory) readWorkspaces(ctx context.Context, window mobileCatalogWindow) (v4WorkspacePage, error) {
	var page v4WorkspacePage
	if err := d.call(ctx, "session.workspace.summaries", window, &page); err != nil {
		return v4WorkspacePage{}, err
	}
	if page.Workspaces == nil || page.NextCursor != "" && window.Cursor == page.NextCursor {
		return v4WorkspacePage{}, errMobileDirectoryIncomplete
	}
	seen := make(map[string]bool, len(page.Workspaces))
	for _, item := range page.Workspaces {
		if item.NonACPSessionCount == nil || *item.NonACPSessionCount < 0 || !filepath.IsAbs(item.Cwd) || strings.IndexByte(item.Cwd, 0) >= 0 {
			return v4WorkspacePage{}, errMobileDirectoryIncomplete
		}
		if seen[item.Cwd] {
			return v4WorkspacePage{}, errMobileDirectoryIncomplete
		}
		seen[item.Cwd] = true
	}
	return page, nil
}

func (d *mobileDirectory) sessionList(ctx context.Context, raw json.RawMessage) (mobileSessionList, error) {
	var params mobileSessionListParams
	if err := readMobileParams(raw, &params); err != nil {
		return mobileSessionList{}, err
	}
	window, err := mobileListWindow(params.Limit, params.Cursor)
	if err != nil {
		return mobileSessionList{}, err
	}
	var rootHash string
	if len(params.RootHash) != 0 {
		if err := json.Unmarshal(params.RootHash, &rootHash); err != nil {
			return mobileSessionList{}, errMobileDirectoryParams
		}
		if !validMobileWorkspaceHash(rootHash) {
			return mobileSessionList{}, errMobileDirectoryParams
		}
	}
	excludeACP := params.ExcludeACP != nil && *params.ExcludeACP
	scope := mobileCatalogScope{rootHash: rootHash, excludeACP: excludeACP, limit: window.Limit}
	cursor, err := d.cursor(params.Cursor, scope)
	if err != nil {
		return mobileSessionList{}, err
	}
	window.Cursor = cursor.native
	worktrees, err := d.worktreeView(ctx)
	if err != nil {
		return mobileSessionList{}, err
	}
	var cwd string
	var directories v4CatalogCwds
	if rootHash != "" {
		cwd = d.workspace[rootHash]
		if cwd == "" {
			return mobileSessionList{}, errMobileWorkspaceRefresh
		}
		directories = worktrees.catalogDirectories(cwd)
	}
	query := v4CatalogParams{
		mobileCatalogWindow: window, Cwd: directories, WithACPSessions: !excludeACP, WithAutomation: true,
	}
	page, err := d.sessions(ctx, query)
	if err != nil {
		return mobileSessionList{}, d.continuationError(params.Cursor, err)
	}
	explicitPage := params.Cursor != "" || params.Limit != nil
	paged := d.mergeCatalog || explicitPage || params.ExcludeACP != nil || rootHash != ""
	if page.NextCursor != "" && !d.mergeCatalog && !explicitPage {
		return mobileSessionList{}, errMobileDirectoryIncomplete
	}
	output := mobileSessionList{Sessions: make([]mobileSessionItem, 0, len(page.Sessions))}
	if paged {
		hasMore := page.NextCursor != ""
		output.HasMore = &hasMore
	}
	for _, row := range page.Sessions {
		item, err := row.mobile(worktrees)
		if err != nil {
			return mobileSessionList{}, err
		}
		if cwd != "" && row.Cwd != cwd && (item.Worktree == nil || item.Worktree.ParentWorkspaceRootHash != rootHash) {
			return mobileSessionList{}, errMobileDirectoryIncomplete
		}
		output.Sessions = append(output.Sessions, item)
	}
	output.NextCursor = d.mobileCursor(mobileCatalogCursor{native: page.NextCursor, scope: scope, worktrees: worktrees})
	return output, nil
}

func (d *mobileDirectory) sessions(ctx context.Context, query v4CatalogParams) (v4CatalogPage, error) {
	var page v4CatalogPage
	if err := d.call(ctx, "session.catalog", query, &page); err != nil {
		return v4CatalogPage{}, err
	}
	if page.Sessions == nil || page.NextCursor != "" && query.Cursor == page.NextCursor {
		return v4CatalogPage{}, errMobileDirectoryIncomplete
	}
	return page, nil
}

func (row v4CatalogRow) mobile(worktrees *mobileWorktreeIndex) (mobileSessionItem, error) {
	if row.ID == "" || !filepath.IsAbs(row.Cwd) || strings.IndexByte(row.Cwd, 0) >= 0 || row.Closed == nil || *row.Closed || row.Running == nil ||
		row.Created == nil || row.Updated == nil || *row.Created > 253402300799999 || *row.Updated > 253402300799999 ||
		row.Approvals == nil || row.Questions == nil || *row.Approvals < 0 || *row.Questions < 0 {
		return mobileSessionItem{}, errMobileDirectoryIncomplete
	}
	title := row.Title
	if strings.TrimSpace(title) == "" {
		title = "New session"
	}
	execution := "idle"
	switch {
	case *row.Approvals > 0:
		execution = "waiting_permission"
	case *row.Questions > 0:
		execution = "waiting_user"
	case *row.Running:
		execution = "running"
	}
	var source string
	switch row.Origin {
	case "acp":
		source = "acp"
	case "automation":
		source = "scheduled"
	}
	hash, label := mobileWorkspaceIdentity(row.Cwd)
	updated := mobileDate(*row.Updated)
	item := mobileSessionItem{
		ID: row.ID, Title: title, Created: mobileDate(*row.Created), Updated: updated, Activity: updated,
		Lifecycle: "active", Execution: execution, PendingInteraction: execution == "waiting_permission" || execution == "waiting_user",
		RootHash: hash, RootLabel: label, Source: source, Preview: row.Preview,
	}
	if worktrees != nil {
		if tree, found := worktrees.byRoot[row.Cwd]; found &&
			(row.SourceCwd == tree.source || (row.SourceCwd == "" && slices.Contains(tree.sessions, row.ID))) {
			parent, label := mobileWorkspaceIdentity(tree.parent)
			item.Worktree = &mobileSessionWorktree{ParentWorkspaceRootHash: parent, Branch: tree.branch, WorkspaceID: hash}
			item.ProjectLabel = label
		}
	}
	return item, nil
}

var (
	errMobileDirectoryParams     = errors.New("Invalid directory request")
	errMobileDirectoryIncomplete = errors.New("The directory could not be read completely. Refresh and try again.")
	errMobileWorkspaceRefresh    = errors.New("Refresh the workspace list and try again.")
)

func readMobileParams(raw json.RawMessage, into any) error {
	if len(raw) == 0 {
		return nil
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return errMobileDirectoryParams
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return errMobileDirectoryParams
	}
	return nil
}

func mobileListWindow(limit *int, cursor string) (mobileCatalogWindow, error) {
	if len(cursor) > 8192 {
		return mobileCatalogWindow{}, errMobileDirectoryParams
	}
	window := mobileCatalogWindow{Limit: mobileCatalogLimit, Cursor: cursor}
	if limit != nil {
		if *limit < 1 || *limit > mobileCatalogLimit {
			return mobileCatalogWindow{}, errMobileDirectoryParams
		}
		window.Limit = *limit
	}
	return window, nil
}

func mobileWorkspaceIdentity(cwd string) (string, string) {
	hash := sha256.Sum256([]byte(cwd))
	label := filepath.Base(cwd)
	if label == string(filepath.Separator) {
		label = filepath.VolumeName(cwd)
		if label == "" {
			label = "Root"
		}
	}
	return fmt.Sprintf("%x", hash), label
}

func validMobileWorkspaceHash(hash string) bool {
	decoded, err := hex.DecodeString(hash)
	return err == nil && len(decoded) == sha256.Size && strings.ToLower(hash) == hash
}

func mobileDate(ms uint64) string {
	return time.UnixMilli(int64(ms)).UTC().Format("2006-01-02T15:04:05.000Z")
}
