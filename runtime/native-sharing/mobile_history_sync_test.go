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

func TestMobileHistoryCheckpointSurvivesReconnectDuringEmptyPage(t *testing.T) {
	dir := t.TempDir()
	workspace := filepath.Join(dir, "project")
	ticket := accountTicket{
		AccountID: "owner", ComputerID: "computer", ClientDeviceID: "app",
		AuthorizedClientID: "grant", Generation: "g1",
	}
	store := newMobileInputStore(dir, ticket)
	secret := []byte("fixture-host-private-key")
	firstTokens := newMobileHistoryTokens(secret, ticket)
	const startText = `{"id":"start","sequence":5,"createAt":1720000000000,"kind":"text","requestId":"turn-request","delta":"First part"}`
	const endText = `{"id":"end","sequence":149,"createAt":1720000000001,"kind":"text","requestId":"turn-request","delta":" and continuation"}`
	target := v4MobileTarget{"s", "real-branch"}

	initial := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		switch request.Method {
		case "session.catalog":
			return fmt.Sprintf(`{"sessions":[{"sessionId":"s","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":true,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case "session.attach":
			return fmt.Sprintf(`{"sessionId":"s","cwd":%q,"defaultBranch":{"branchId":"real-branch","sequence":100}}`, workspace)
		case "session.history.mobile":
			var params v4MobileHistoryParams
			if err := json.Unmarshal(request.Params, &params); err != nil || params.v4MobileTarget != target {
				t.Errorf("history used another target: %s", request.Params)
				return ""
			}
			switch {
			case params.After == nil && params.Through == nil:
				return `{"items":[` + startText + `],"through":100,"nextAfter":100,"done":true,"historySource":"live_owner","execution":"running"}`
			case params.After != nil && *params.After == 100 && params.Through == nil:
				return `{"items":[],"through":148,"nextAfter":124,"done":false,"historySource":"live_owner"}`
			case params.After != nil && *params.After == 124 && params.Through != nil && *params.Through == 148:
				return `{"items":[],"through":148,"nextAfter":148,"done":true,"historySource":"live_owner"}`
			}
		}
		t.Errorf("unexpected initial backend call: %s %s", request.Method, request.Params)
		return ""
	})
	initial.active = nil
	initial.input = nil
	call := func(b *mobileBusiness, method string, params string) mobileResponse {
		t.Helper()
		return b.respond(t.Context(), mobileRequest{Version: "2.0", ID: json.RawMessage(`1`), Method: method, Params: json.RawMessage(params)})
	}
	if reply := call(initial, "session.history.sync", `{}`); reply.Error == nil || reply.Error.Code != -32601 {
		t.Fatalf("sync available without negotiation: %+v", reply)
	}
	initial.historyTokens = &firstTokens
	loaded := call(initial, "session.load", `{"sessionId":"s","includeCheckpoint":true}`)
	window, ok := loaded.Result.(mobileLoadReply)
	if !ok || window.BranchID != target.BranchID || window.Checkpoint == "" || len(window.Messages) != 1 {
		t.Fatalf("load did not establish an independent checkpoint: %+v", loaded)
	}
	syncParams := func(checkpoint, page string) string {
		params := mobileHistorySyncParams{v4MobileTarget: target, Checkpoint: checkpoint}
		if page != "" {
			params.Page, _ = json.Marshal(page)
		}
		raw, _ := json.Marshal(params)
		return string(raw)
	}
	empty := call(initial, "session.history.sync", syncParams(window.Checkpoint, ""))
	partial, ok := empty.Result.(mobileHistoryDelta)
	if !ok || partial.BaseCheckpoint != window.Checkpoint || partial.Checkpoint == window.Checkpoint ||
		partial.NextPage == "" || partial.Changes == nil || len(partial.Changes) != 0 {
		t.Fatalf("empty page lost progress: %+v", empty)
	}
	continued := call(initial, "session.history.sync", syncParams(partial.Checkpoint, partial.NextPage))
	pinned, ok := continued.Result.(mobileHistoryDelta)
	if !ok || pinned.BaseCheckpoint != partial.Checkpoint || pinned.Checkpoint == partial.Checkpoint || pinned.NextPage != "" || len(pinned.Changes) != 0 {
		t.Fatalf("continuation changed its pinned watermark: %+v", continued)
	}

	reopened := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		var params v4MobileHistoryParams
		if err := json.Unmarshal(request.Params, &params); err == nil && request.Method == "session.history.mobile" && params.v4MobileTarget == target {
			switch {
			case params.After != nil && *params.After == 124 && params.Through == nil:
				return `{"items":[` + endText + `],"through":149,"nextAfter":149,"done":true,"historySource":"live_owner"}`
			case params.After == nil && params.Through != nil && *params.Through == 149:
				return `{"items":[` + startText + "," + endText + `],"through":149,"nextAfter":149,"done":true,"historySource":"live_owner"}`
			case params.After != nil && *params.After == 149 && params.Through == nil:
				return `{"items":[{"id":"user","sequence":150,"createAt":1720000000002,"kind":"user","text":["Next input"]}],"through":150,"nextAfter":150,"done":true,"historySource":"live_owner"}`
			}
		}
		t.Errorf("unexpected reconnect backend call: %s %s", request.Method, request.Params)
		return ""
	})
	reopened.active = nil
	ticket.ID = "different-ticket"
	secondTokens := newMobileHistoryTokens(secret, ticket)
	reopened.historyTokens = &secondTokens
	expired := call(reopened, "session.history.sync", syncParams(partial.Checkpoint, partial.NextPage))
	if expired.Result != (mobileHistoryReset{"reset", "page_expired"}) {
		t.Fatalf("a continuation crossed connections: %+v", expired)
	}
	otherBranch := strings.Replace(syncParams(partial.Checkpoint, ""), "real-branch", "other", 1)
	if result := call(reopened, "session.history.sync", otherBranch); result.Result != (mobileHistoryReset{"reset", "target_changed"}) {
		t.Fatalf("a checkpoint crossed branches: %+v", result)
	}
	resumed := call(reopened, "session.history.sync", syncParams(partial.Checkpoint, ""))
	delta, ok := resumed.Result.(mobileHistoryDelta)
	if !ok || delta.BaseCheckpoint != partial.Checkpoint || delta.Checkpoint == pinned.Checkpoint ||
		delta.NextPage != "" || len(delta.Changes) != 1 || delta.Changes[0].Op != "upsert" {
		t.Fatalf("resume lost the newer row: %+v", resumed)
	}
	row := delta.Changes[0].Message
	if row.ID != window.Messages[0].ID || len(row.Parts) != 1 || row.Parts[0].Text == nil ||
		*row.Parts[0].Text != "First part and continuation" {
		t.Fatalf("assistant upsert omitted the row's previous text: %+v", row)
	}
	appended := call(reopened, "session.history.sync", syncParams(delta.Checkpoint, ""))
	appendDelta, ok := appended.Result.(mobileHistoryDelta)
	if !ok || len(appendDelta.Changes) != 1 || appendDelta.Changes[0].Message.ID != mobileMessageID(target, "user", "user") ||
		*appendDelta.Changes[0].Message.Parts[0].Text != "Next input" {
		t.Fatalf("append did not yield a complete user row: %+v", appended)
	}
	ticket.Generation = "g2"
	otherGrant := newMobileHistoryTokens(secret, ticket)
	reopened.historyTokens = &otherGrant
	if result := call(reopened, "session.history.sync", syncParams(partial.Checkpoint, "")); result.Result != (mobileHistoryReset{"reset", "checkpoint_invalid"}) {
		t.Fatalf("a checkpoint crossed authorization generations: %+v", result)
	}
	reopened.inputAuthorize = func(_ context.Context) error { return errors.New("revoked") }
	if result := call(reopened, "session.history.sync", syncParams(partial.Checkpoint, "")); result.Error == nil || result.Error.Code != -32000 {
		t.Fatalf("revoked authorization was treated as a reset: %+v", result)
	}
}
