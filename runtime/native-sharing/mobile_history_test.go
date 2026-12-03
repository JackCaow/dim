package main

import (
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
)

func TestMobileConversationHistoryAndSubscription(t *testing.T) {
	conn, native := net.Pipe()
	t.Cleanup(func() { conn.Close(); native.Close() })
	frames := make(chan mobileBackendMessage)
	business := mobileBusiness{reader: frames, writer: json.NewEncoder(conn), closer: conn, mobileRead: true}
	business.directory.call = business.call
	workspace := filepath.Join(t.TempDir(), "project")
	go func() {
		input := json.NewDecoder(native)
		historyCalls := 0
		for {
			var request struct {
				ID     uint64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if input.Decode(&request) != nil {
				return
			}
			var result string
			switch request.Method {
			case "session.catalog":
				var params v4CatalogParams
				if err := json.Unmarshal(request.Params, &params); err != nil || len(params.SessionIDs) != 1 {
					t.Errorf("catalog request is missing unique session: %s", request.Params)
					return
				}
				result = fmt.Sprintf(`{"sessions":[{"sessionId":%q,"cwd":%q,"title":"Example","createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, params.SessionIDs[0], workspace)
			case "session.attach":
				var params v4MobileAttach
				if err := json.Unmarshal(request.Params, &params); err != nil || !params.Mobile || params.Cwd != workspace {
					t.Errorf("invalid attach: %s", request.Params)
					return
				}
				result = fmt.Sprintf(`{"sessionId":%q,"cwd":%q,"defaultBranch":{"branchId":"selected","sequence":20}}`, params.SessionID, workspace)
			case "session.history.mobile":
				historyCalls++
				var params v4MobileHistoryParams
				if err := json.Unmarshal(request.Params, &params); err != nil || params.BranchID != "selected" {
					t.Errorf("history lost its selected branch: %s", request.Params)
					return
				}
				switch historyCalls {
				case 1:
					if params.Before != nil || params.Through != nil {
						t.Errorf("initial read pinned a head before attach: %s", request.Params)
					}
					// 22 is already in the initial history, 23 must follow the reply.
					frames <- mobileBackendMessage{Method: "session.mobile.event", Params: json.RawMessage(`{"sessionId":"a","branchId":"selected","event":{"id":"text-2","sequence":22,"createAt":1720000000000,"kind":"text","delta":"world","requestId":"new"}}`)}
					frames <- mobileBackendMessage{Method: "session.mobile.event", Params: json.RawMessage(`{"sessionId":"a","branchId":"sibling","event":{"id":"sibling","sequence":90,"createAt":1720000000000,"kind":"text","delta":"private sibling","requestId":"new"}}`)}
					frames <- mobileBackendMessage{Method: "session.mobile.event", Params: json.RawMessage(`{"sessionId":"a","branchId":"selected","event":{"id":"text-3","sequence":23,"createAt":1720000000001,"kind":"text","delta":"!","requestId":"new"}}`)}
					result = `{"items":[{"id":"new-user","sequence":19,"createAt":1720000000000,"kind":"user","text":["new question"]},{"id":"new-turn","sequence":20,"createAt":1720000000000,"kind":"turn_start","turnId":"new-turn"},{"id":"text-1","sequence":21,"createAt":1720000000000,"kind":"text","requestId":"new","delta":"hello "},{"id":"text-2","sequence":22,"createAt":1720000000000,"kind":"text","requestId":"new","delta":"world"}],"through":22,"nextAfter":22,"nextBefore":19,"done":false,"historySource":"live_owner"}`
				case 2:
					if params.Before == nil || *params.Before != 19 || params.Through == nil || *params.Through != 22 {
						t.Errorf("history continuation changed H or its exclusive cursor: %s", request.Params)
					}
					result = `{"items":[{"id":"old-user","sequence":10,"createAt":1720000000000,"kind":"user","text":["old question"]},{"id":"old-turn","sequence":11,"createAt":1720000000000,"kind":"turn_start","turnId":"old-turn"},{"id":"old-text","sequence":12,"createAt":1720000000000,"kind":"text","requestId":"old","delta":"old answer"}],"through":22,"nextAfter":22,"nextBefore":10,"done":true,"historySource":"live_owner"}`
				case 3:
					if params.SessionID != "b" || params.Through != nil {
						t.Errorf("a second session reused old history: %s", request.Params)
					}
					frames <- mobileBackendMessage{Method: "session.mobile.event", Params: json.RawMessage(`{"sessionId":"a","branchId":"selected","event":{"id":"stale","sequence":24,"createAt":1720000000001,"kind":"text","delta":"stale","requestId":"new"}}`)}
					result = `{"items":[],"through":20,"nextAfter":20,"done":true,"historySource":"live_owner"}`
				default:
					t.Errorf("unexpected history backend call: %s", request.Params)
					return
				}
			case "session.detach":
				if string(request.Params) != `{"sessionId":"a"}` {
					t.Errorf("switching detached the wrong Session: %s", request.Params)
				}
				result = `{}`
			default:
				t.Errorf("unexpected native request: %s", request.Method)
				return
			}
			id := request.ID
			select {
			case frames <- mobileBackendMessage{ID: &id, Result: json.RawMessage(result)}:
			case <-t.Context().Done():
				return
			}
		}
	}()

	request := func(method, params string) mobileResponse {
		t.Helper()
		return business.respond(t.Context(), mobileRequest{Version: "2.0", ID: json.RawMessage(`1`), Method: method, Params: json.RawMessage(params)})
	}
	load := request("session.load", `{"sessionId":"a","endpointId":"endpoint","projectId":"project","limit":1,"readAccess":true,"includeTarget":true}`)
	window, ok := load.Result.(mobileLoadReply)
	if !ok || load.Error != nil || window.Session.ID != "a" || window.BranchID != "selected" || window.Source != "live_owner" ||
		window.Access == nil || len(window.Messages) != 1 || *window.Messages[0].Parts[0].Text != "hello world" || window.BeforeMessageID != window.Messages[0].ID {
		t.Fatalf("invalid initial result: %#v", load)
	}
	var notices []mobileNotification
	send := func(notice mobileNotification) error { notices = append(notices, notice); return nil }
	if err := business.flushNotices(send); err != nil || len(notices) != 1 || notices[0].Method != "event/text:delta" {
		t.Fatalf("replayed history or leaked another branch: %+v, %v", notices, err)
	}
	delta := notices[0].Params.(mobileDeltaNotice)
	if delta.Delta != "!" || delta.MessageID != window.Messages[0].ID {
		t.Fatalf("live handoff lost assistant message identity: %+v", delta)
	}
	if response := request("session.messages.load_older", `{"sessionId":"b","beforeMessageId":"other"}`); response.Error == nil {
		t.Fatal("a different target used the cursor")
	}
	older := request("session.messages.load_older", fmt.Sprintf(`{"sessionId":"a","beforeMessageId":%q,"limit":8}`, window.BeforeMessageID))
	olderResult, ok := older.Result.(mobileLoadReply)
	if !ok || older.Error != nil || olderResult.HasMore || len(olderResult.Messages) != 3 ||
		*olderResult.Messages[0].Parts[0].Text != "old question" || *olderResult.Messages[2].Parts[0].Text != "new question" {
		t.Fatalf("incomplete or incorrectly ordered older page: %#v", older)
	}
	second := request("session.load", `{"sessionId":"b"}`)
	wire, err := json.Marshal(second)
	if err != nil || second.Error != nil || !strings.Contains(string(wire), `"messages":[]`) || strings.Contains(string(wire), workspace) {
		t.Fatalf("invalid empty history: %s, %v", wire, err)
	}
	if err := business.flushNotices(send); err != nil || len(notices) != 1 {
		t.Fatalf("old subscription survived newer load: %+v, %v", notices, err)
	}
}
