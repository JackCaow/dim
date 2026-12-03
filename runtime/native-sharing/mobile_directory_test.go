package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMobileDirectoryWire(t *testing.T) {
	workspace := filepath.Join(t.TempDir(), "project")
	directory := mobileDirectory{}
	mode := "ready"
	directory.call = func(_ context.Context, method string, params, output any) error {
		raw, err := json.Marshal(params)
		if err != nil {
			return err
		}
		switch method {
		case "session.workspace.summaries":
			if string(raw) != "{\"limit\":200}" {
				t.Fatalf("unexpected workspace request: %s", raw)
			}
			summary := fmt.Sprintf("{\"workspaces\":[{\"cwd\":%q,\"sessionCount\":1,\"nonAcpSessionCount\":1,\"createdAt\":1720000000000,\"latestUpdatedAt\":1720000001000}]}", workspace)
			return json.Unmarshal([]byte(summary), output)
		case "session.catalog":
			var request struct {
				Cwd             string
				Limit           int
				WithACPSessions bool
			}
			if err := json.Unmarshal(raw, &request); err != nil {
				return err
			}
			if mode == "filtered" && (request.Cwd != workspace || request.Limit != 1 || request.WithACPSessions) {
				t.Fatalf("invalid owner scope %s", raw)
			}
			reply := fmt.Sprintf("{\"sessions\":[{\"sessionId\":\"s1\",\"cwd\":%q,\"createdAt\":1720000000000,\"updatedAt\":1720000001000,\"closed\":false,\"running\":true,\"pendingApprovalCount\":1,\"pendingQuestionCount\":0,\"origin\":\"client\"}]}", workspace)
			if mode == "needs-next-page" {
				reply = strings.TrimSuffix(reply, "}") + ",\"nextCursor\":\"opaque-owner-cursor\"}"
			}
			return json.Unmarshal([]byte(reply), output)
		default:
			t.Fatalf("unexpected request %s", method)
			return nil
		}
	}

	workspaces, err := directory.workspaceList(t.Context(), json.RawMessage("{\"includeCreationTargets\":true,\"includeTerminalSessions\":true}"))
	if err != nil || len(workspaces.Workspaces) != 1 {
		t.Fatalf("workspaces=%+v err=%v", workspaces, err)
	}
	root := workspaces.Workspaces[0]
	wire, err := json.Marshal(workspaces)
	if err != nil || strings.Contains(string(wire), workspace) || root.RootLabel != "project" || len(root.RootHash) != 64 {
		t.Fatalf("invalid mobile workspace payload: %s err=%v", wire, err)
	}
	sessions, err := directory.sessionList(t.Context(), nil)
	if err != nil || len(sessions.Sessions) != 1 || sessions.HasMore != nil {
		t.Fatalf("sessions=%+v err=%v", sessions, err)
	}
	row := sessions.Sessions[0]
	if row.RootHash != root.RootHash || row.Execution != "waiting_permission" || !row.PendingInteraction ||
		row.Updated != "2024-07-03T09:46:41.000Z" || row.Title != "New session" {
		t.Fatalf("invalid legacy session projection %+v", row)
	}
	mode = "filtered"
	scoped, err := directory.sessionList(t.Context(), json.RawMessage(fmt.Sprintf("{\"workspaceRootHash\":%q,\"limit\":1,\"excludeAcp\":true}", root.RootHash)))
	if err != nil || len(scoped.Sessions) != 1 || scoped.HasMore == nil || *scoped.HasMore {
		t.Fatalf("scoped sessions=%+v err=%v", scoped, err)
	}
	if _, err := directory.sessionList(t.Context(), json.RawMessage("{\"workspaceRootHash\":\""+strings.Repeat("a", 64)+"\"}")); !errors.Is(err, errMobileWorkspaceRefresh) {
		t.Fatalf("unknown root unexpectedly resolved, err=%v", err)
	}
	mode = "needs-next-page"
	if _, err := directory.sessionList(t.Context(), nil); !errors.Is(err, errMobileDirectoryIncomplete) {
		t.Fatalf("incomplete unpaged legacy directory accepted, err=%v", err)
	}
}

func TestMobileCatalogMergeKeepsRoutesAcrossPartialRefreshes(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "project")
	other := filepath.Join(t.TempDir(), "other")
	var partial bool
	d := mobileDirectory{call: func(_ context.Context, method string, params, output any) error {
		switch method {
		case "session.workspace.summaries":
			reply := fmt.Sprintf(`{"workspaces":[{"cwd":%q,"nonAcpSessionCount":1},{"cwd":%q,"nonAcpSessionCount":1}]}`, parent, other)
			if partial {
				reply = fmt.Sprintf(`{"workspaces":[{"cwd":%q,"nonAcpSessionCount":1}],"nextCursor":"workspace-owner-page"}`, other)
			}
			return json.Unmarshal([]byte(reply), output)
		case "session.catalog":
			query := params.(v4CatalogParams)
			if !slices.Equal(query.Cwd, []string{parent}) {
				t.Fatalf("partial refresh altered the requested route: %+v", query)
			}
			reply := fmt.Sprintf(`{"sessions":[{"sessionId":"s","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}],"nextCursor":"session-owner-page"}`, parent)
			return json.Unmarshal([]byte(reply), output)
		default:
			t.Fatalf("unexpected owner call %s", method)
			return nil
		}
	}}
	if _, err := d.workspaceList(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	hash, _ := mobileWorkspaceIdentity(parent)
	sessionParams := json.RawMessage(fmt.Sprintf(`{"workspaceRootHash":%q,"excludeAcp":true}`, hash))
	if _, err := d.sessionList(t.Context(), sessionParams); !errors.Is(err, errMobileDirectoryIncomplete) {
		t.Fatalf("legacy filters should not imply support for partial lists: %v", err)
	}

	partial, d.mergeCatalog = true, true
	page, err := d.workspaceList(t.Context(), nil)
	if err != nil || page.HasMore == nil || !*page.HasMore || page.NextCursor == "" || page.NextCursor == "workspace-owner-page" ||
		len(page.Workspaces) != 1 || d.workspace[hash] != parent {
		t.Fatalf("partial workspace refresh lost known routes or exposed an owner cursor: %+v, %v", page, err)
	}
	sessions, err := d.sessionList(t.Context(), sessionParams)
	if err != nil || sessions.HasMore == nil || !*sessions.HasMore || sessions.NextCursor == "" || sessions.NextCursor == "session-owner-page" ||
		len(sessions.Sessions) != 1 || sessions.Sessions[0].ID != "s" {
		t.Fatalf("merge-enabled reader did not get a partial session list: %+v, %v", sessions, err)
	}
}

func TestMobileGroupedCatalogOpensTheActualWorktree(t *testing.T) {
	dir := t.TempDir()
	parent := filepath.Join(dir, "first", "same-name")
	unrelated := filepath.Join(dir, "second", "same-name")
	child := filepath.Join(dir, "managed", "a")
	nested := filepath.Join(dir, "managed", "b")
	unverified := filepath.Join(dir, "managed", "unverified")
	parentHash, _ := mobileWorkspaceIdentity(parent)
	unrelatedHash, _ := mobileWorkspaceIdentity(unrelated)
	childHash, _ := mobileWorkspaceIdentity(child)
	nestedHash, _ := mobileWorkspaceIdentity(nested)
	unverifiedHash, _ := mobileWorkspaceIdentity(unverified)
	workspace := func(cwd string, count int) string {
		return fmt.Sprintf(`{"cwd":%q,"nonAcpSessionCount":%d}`, cwd, count)
	}
	worktree := func(cwd, source, branch, session string, missing bool) string {
		return fmt.Sprintf(`{"root":%q,"sourceCwd":%q,"branch":%q,"sessions":[%q],"missing":%v,"gitMissing":false,"unknown":false,"unregistered":false}`, cwd, source, branch, session, missing)
	}
	session := func(id, cwd, source string) string {
		return fmt.Sprintf(`{"sessionId":%q,"cwd":%q,"sourceCwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}`, id, cwd, source)
	}
	b := inputTestBusiness(t, newMobileInputStore(dir, accountTicket{AccountID: "fixture"}), func(request mobileInputTestRequest) string {
		switch request.Method {
		case "worktree.list":
			return `{"worktrees":[` + strings.Join([]string{
				worktree(child, parent, "feature/a", "s-a", false),
				worktree(nested, child, "feature/b", "s-b", false),
				worktree(unverified, parent, "missing", "independent", true),
			}, ",") + "]}"
		case "session.workspace.summaries":
			var params mobileCatalogWindow
			if json.Unmarshal(request.Params, &params) == nil {
				switch params.Cursor {
				case "":
					return `{"workspaces":[` + workspace(child, 0) + "," + workspace(unrelated, 1) + `],"nextCursor":"raw-next"}`
				case "raw-next":
					return `{"workspaces":[` + workspace(nested, 1) + "," + workspace(unverified, 1) + "]}"
				}
			}
		case "session.catalog":
			var params struct {
				mobileCatalogWindow
				Cwd        json.RawMessage `json:"cwd"`
				SessionIDs []string        `json:"sessionIds"`
			}
			if json.Unmarshal(request.Params, &params) != nil {
				break
			}
			if slices.Equal(params.SessionIDs, []string{"s-b"}) && len(params.Cwd) == 0 {
				return `{"sessions":[` + session("s-b", nested, "") + "]}"
			}
			var cwds []string
			if json.Unmarshal(params.Cwd, &cwds) != nil || !slices.Equal(cwds, []string{parent, child, nested}) || params.Limit != 1 {
				break
			}
			switch params.Cursor {
			case "":
				return `{"sessions":[` + session("s-a", child, parent) + `],"nextCursor":"session-next"}`
			case "session-next":
				return `{"sessions":[` + session("s-b", nested, "") + "]}"
			}
		case "session.attach":
			var params v4MobileAttach
			if json.Unmarshal(request.Params, &params) == nil &&
				params == (v4MobileAttach{SessionID: "s-b", Cwd: nested, Mobile: true}) {
				return fmt.Sprintf(`{"sessionId":"s-b","cwd":%q,"defaultBranch":{"branchId":"original","sequence":0}}`, nested)
			}
		case "session.history.mobile":
			var params v4MobileHistoryParams
			if json.Unmarshal(request.Params, &params) == nil && params.v4MobileTarget == (v4MobileTarget{"s-b", "original"}) {
				return `{"items":[],"through":0,"nextAfter":0,"done":true,"historySource":"live_owner","execution":"idle"}`
			}
		}
		t.Errorf("unexpected owner request: %s %s", request.Method, request.Params)
		return ""
	})
	b.active = nil
	b.directory.groupWorktrees = true
	call := func(method, params string) mobileResponse {
		t.Helper()
		return b.respond(t.Context(), mobileRequest{Version: "2.0", ID: json.RawMessage(`1`), Method: method, Params: json.RawMessage(params)})
	}
	if reply := call("worktree.remove", `{"taskId":"a"}`); reply.Error == nil || reply.Error.Code != -32601 {
		t.Fatalf("read-only negotiation exposed worktree management: %+v", reply)
	}
	first := call("workspace.list", `{"limit":1,"excludeAcp":true,"includeAcpVisibility":true}`)
	firstProjects, ok := first.Result.(mobileWorkspaceList)
	if !ok || len(firstProjects.Workspaces) != 1 || firstProjects.Workspaces[0].RootHash != parentHash ||
		firstProjects.Workspaces[0].ACPHidden == nil || !*firstProjects.Workspaces[0].ACPHidden || firstProjects.NextCursor == "" {
		t.Fatalf("parent without direct sessions did not inherit the worktree's visibility: %+v", first)
	}
	advance := func(cursor string) mobileWorkspaceList {
		t.Helper()
		reply := call("workspace.list", fmt.Sprintf(`{"limit":1,"excludeAcp":true,"includeAcpVisibility":true,"cursor":%q}`, cursor))
		page, ok := reply.Result.(mobileWorkspaceList)
		if !ok || len(page.Workspaces) != 1 {
			t.Fatalf("invalid grouped workspace page: %+v", reply)
		}
		return page
	}
	secondProjects := advance(firstProjects.NextCursor)
	if secondProjects.Workspaces[0].RootHash != unrelatedHash || secondProjects.Workspaces[0].RootLabel != firstProjects.Workspaces[0].RootLabel {
		t.Fatalf("same-name workspaces were conflated: %+v", secondProjects)
	}
	lastProjects := advance(secondProjects.NextCursor)
	if lastProjects.Workspaces[0].RootHash != unverifiedHash || lastProjects.NextCursor != "" {
		t.Fatalf("unverified worktree was grouped or projects repeated across pages: %+v", lastProjects)
	}
	list := func(cursor string) mobileSessionList {
		t.Helper()
		reply := call("session.list", fmt.Sprintf(`{"workspaceRootHash":%q,"limit":1,"cursor":%q}`, parentHash, cursor))
		page, ok := reply.Result.(mobileSessionList)
		if !ok || len(page.Sessions) != 1 || page.Sessions[0].Worktree == nil {
			t.Fatalf("invalid grouped session page: %+v", reply)
		}
		wire, err := json.Marshal(page)
		if err != nil || strings.Contains(string(wire), dir) {
			t.Fatalf("published an absolute path: %s, %v", wire, err)
		}
		return page
	}
	firstSession := list("")
	one := firstSession.Sessions[0]
	if one.RootHash != childHash || *one.Worktree != (mobileSessionWorktree{parentHash, childHash, "feature/a"}) || firstSession.NextCursor == "" {
		t.Fatalf("first session lost its worktree and parent identities: %+v", firstSession)
	}
	secondSession := list(firstSession.NextCursor)
	two := secondSession.Sessions[0]
	if two.RootHash != nestedHash || *two.Worktree != (mobileSessionWorktree{parentHash, nestedHash, "feature/b"}) || secondSession.NextCursor != "" {
		t.Fatalf("verified nested worktree did not retain its route: %+v", secondSession)
	}
	loaded := call("session.load", fmt.Sprintf(`{"sessionId":"s-b","endpointId":"com","projectId":%q}`, "com:"+parentHash))
	load, ok := loaded.Result.(mobileLoadReply)
	if !ok || load.Session == nil || load.Session.RootHash != nestedHash || load.Session.Worktree == nil ||
		b.active == nil || b.active.v4MobileTarget != (v4MobileTarget{"s-b", "original"}) {
		t.Fatalf("parent route did not open the original session: %+v", loaded)
	}
	if reply := call("session.load", fmt.Sprintf(`{"sessionId":"s-b","projectId":%q}`, unrelatedHash)); reply.Error == nil || reply.Error.Code != -32602 {
		t.Fatalf("unrelated same-name workspace opened the worktree: %+v", reply)
	}
	b.directory.workspace = nil
	if reply := call("session.load", fmt.Sprintf(`{"sessionId":"s-b","projectId":%q}`, unrelatedHash)); reply.Error == nil || reply.Error.Code != -32602 {
		t.Fatalf("a fresh connection bypassed the scoped route check: %+v", reply)
	}
	refreshed := call("workspace.list", `{"limit":1}`)
	if refreshed.Error != nil {
		t.Fatalf("could not refresh grouped workspace view: %+v", refreshed)
	}
	stale := call("session.list", fmt.Sprintf(`{"workspaceRootHash":%q,"limit":1,"cursor":%q}`, parentHash, firstSession.NextCursor))
	if stale.Error == nil || stale.Error.Code != -32602 {
		t.Fatalf("a session cursor crossed worktree snapshots: %+v", stale)
	}
}

func TestMobileDirectoryKeepsNativeCursorsPrivate(t *testing.T) {
	workspace := filepath.Join(t.TempDir(), "project")
	nativeCursor := "owner-pagination:" + workspace
	var calls int
	var ownerRejected bool
	directory := mobileDirectory{call: func(_ context.Context, method string, params, output any) error {
		calls++
		var cursor string
		var reply string
		switch method {
		case "session.workspace.summaries":
			cursor = params.(mobileCatalogWindow).Cursor
			reply = fmt.Sprintf(`{"workspaces":[{"cwd":%q,"nonAcpSessionCount":1}]}`, workspace)
		case "session.catalog":
			query := params.(v4CatalogParams)
			cursor = query.Cursor
			if len(query.Cwd) != 1 || query.Cwd[0] != workspace || query.WithACPSessions {
				t.Fatalf("unexpected session query %+v", query)
			}
			reply = fmt.Sprintf(`{"sessions":[{"sessionId":"s1","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		default:
			t.Fatalf("unexpected method %s", method)
		}
		if cursor == "" {
			reply = strings.TrimSuffix(reply, "}") + fmt.Sprintf(`,"nextCursor":%q}`, nativeCursor)
		} else if cursor != nativeCursor {
			t.Fatalf("non-native cursor reached the owner: %q", cursor)
		} else if ownerRejected {
			return errMobileBackendInvalidParams
		}
		return json.Unmarshal([]byte(reply), output)
	}}
	first, err := directory.workspaceList(t.Context(), json.RawMessage(`{"limit":1}`))
	if err != nil || first.NextCursor == "" || first.NextCursor == nativeCursor || len(first.Workspaces) != 1 {
		t.Fatalf("unsafe initial workspace page: %+v, %v", first, err)
	}
	root := first.Workspaces[0].RootHash
	workspacePage := func(cursor, filters string) error {
		_, err := directory.workspaceList(t.Context(), json.RawMessage(fmt.Sprintf(`{"limit":1,"cursor":%q%s}`, cursor, filters)))
		return err
	}
	sessionPage := func(cursor, hash string, exclude bool) (mobileSessionList, error) {
		return directory.sessionList(t.Context(), json.RawMessage(fmt.Sprintf(`{"limit":1,"workspaceRootHash":%q,"excludeAcp":%v,"cursor":%q}`, hash, exclude, cursor)))
	}
	if err := workspacePage(nativeCursor, ""); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("a native cursor was accepted: %v", err)
	}
	if err := workspacePage(first.NextCursor, `,"excludeAcp":true`); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("a changed workspace filter was accepted: %v", err)
	}
	if _, err := sessionPage(first.NextCursor, root, true); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("a workspace cursor crossed into session listing: %v", err)
	}
	for _, hash := range []string{`null`, `""`} {
		if _, err := directory.sessionList(t.Context(), json.RawMessage(`{"workspaceRootHash":`+hash+`}`)); !errors.Is(err, errMobileDirectoryParams) {
			t.Fatalf("explicit invalid scope %s was accepted: %v", hash, err)
		}
	}
	if calls != 1 {
		t.Fatalf("invalid requests reached the owner: %d calls", calls)
	}
	if err := workspacePage(first.NextCursor, ""); err != nil {
		t.Fatal(err)
	}
	firstSession, err := sessionPage("", root, true)
	if err != nil || firstSession.NextCursor == "" || firstSession.NextCursor == nativeCursor {
		t.Fatalf("unsafe session cursor: %+v, %v", firstSession, err)
	}
	if _, err := sessionPage(firstSession.NextCursor, strings.Repeat("f", 64), true); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("a session cursor crossed into another workspace: %v", err)
	}
	if _, err := sessionPage(firstSession.NextCursor, root, false); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("a session cursor accepted a changed filter: %v", err)
	}
	if page, err := sessionPage(firstSession.NextCursor, root, true); err != nil || page.NextCursor != "" || *page.HasMore {
		t.Fatalf("session continuation: %+v, %v", page, err)
	}
	otherConnection := mobileDirectory{call: directory.call}
	if _, err := otherConnection.workspaceList(t.Context(), json.RawMessage(fmt.Sprintf(`{"limit":1,"cursor":%q}`, first.NextCursor))); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("cursor crossed connection boundary: %v", err)
	}
	ownerRejected = true
	if err := workspacePage(first.NextCursor, ""); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("an owner-invalidated cursor did not signal a fresh initial page: %v", err)
	}
	ownerRejected = false
	callsBeforeRetry := calls
	if err := workspacePage(first.NextCursor, ""); !errors.Is(err, errMobileDirectoryParams) || calls != callsBeforeRetry {
		t.Fatalf("an owner-invalidated cursor was sent again: %v", err)
	}
	later, err := directory.workspaceList(t.Context(), json.RawMessage(`{"limit":1}`))
	if err != nil || later.NextCursor == "" {
		t.Fatalf("new workspace page: %+v, %v", later, err)
	}
	for range mobileCatalogCursorLimit {
		if _, err := directory.workspaceList(t.Context(), json.RawMessage(`{"limit":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := workspacePage(later.NextCursor, ""); !errors.Is(err, errMobileDirectoryParams) {
		t.Fatalf("an evicted cursor was accepted: %v", err)
	}
}
