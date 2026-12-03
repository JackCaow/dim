package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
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
			if query.Cwd != workspace || query.WithACPSessions {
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
