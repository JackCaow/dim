package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
)

func TestMobileForkPinsTheOriginalRootAndOpensOnlyTheReturnedSession(t *testing.T) {
	workspace := filepath.Join(t.TempDir(), "actual-worktree")
	var nativeCalls atomic.Int32
	b := inputTestBusiness(t, newMobileInputStore(t.TempDir(), accountTicket{}), func(request mobileInputTestRequest) string {
		nativeCalls.Add(1)
		switch request.Method {
		case mobileForkResolve:
			if string(request.Params) != `{"sessionId":"s","branchId":"main","anchor":{"kind":"assistant","id":"real-request"}}` {
				t.Errorf("fork did not resolve the original visible identity: %s", request.Params)
			}
			return `{"at":18}`
		case "session.fork":
			if string(request.Params) != `{"sessionId":"s","at":18}` {
				t.Errorf("fork did not copy the resolved immutable cutoff: %s", request.Params)
			}
			return `{"sessionId":"copy","sequence":20}`
		case "session.catalog":
			var params v4CatalogParams
			if json.Unmarshal(request.Params, &params) != nil || !slices.Equal(params.SessionIDs, []string{"copy"}) || params.Limit != 1 {
				t.Errorf("fork lookup broadened the catalog query: %s", request.Params)
			}
			return fmt.Sprintf(`{"sessions":[{"sessionId":"copy","cwd":%q,"title":"Actual copy title","createdAt":1720000000000,"updatedAt":1720000000001,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case "session.attach":
			var params v4MobileAttach
			if json.Unmarshal(request.Params, &params) != nil || params.SessionID != "copy" || params.Cwd != workspace || !params.Mobile {
				t.Errorf("the explicit load did not attach the actual new workspace: %s", request.Params)
			}
			return fmt.Sprintf(`{"sessionId":"copy","cwd":%q,"defaultBranch":{"branchId":"main","sequence":20}}`, workspace)
		case "session.history.mobile":
			return `{"items":[],"through":20,"nextAfter":20,"done":true,"execution":"idle","historySource":"live_owner"}`
		case "session.detach":
			if string(request.Params) != `{"sessionId":"s"}` {
				t.Errorf("the new load detached another conversation: %s", request.Params)
			}
			return `{}`
		}
		t.Errorf("unexpected native RPC %s after fork", request.Method)
		return ""
	})
	b.active.BranchID, b.active.cwd = "main", workspace
	const id = `["s","main","assistant","real-request"]`
	params := fmt.Sprintf(`{"sessionId":"s","messageId":%q}`, id)
	fork := func(raw string) mobileResponse { return callMobileControl(t, b, "session.fork", raw) }
	if reply := fork(params); reply.Error == nil || reply.Error.Code != -32601 {
		t.Fatalf("unnegotiated fork: %+v", reply)
	}
	b.features.fork = true
	if reply := fork(params); reply.Error == nil || reply.Error.Code != -32602 {
		t.Fatalf("anchor was accepted without its capability: %+v", reply)
	}
	b.features.forkAnchor = true
	for _, malformed := range []string{
		`{"sessionId":"another"}`, `{"sessionId":"s","messageId":null}`, `{"sessionId":"s","messageId":"1234"}`,
		`{"sessionId":"s","messageId":"[\"other\",\"main\",\"assistant\",\"real-request\"]"}`,
		`{"sessionId":"s","messageId":"[\"s\",\"child\",\"assistant\",\"real-request\"]"}`,
	} {
		if reply := fork(malformed); reply.Error == nil || reply.Error.Code != -32602 {
			t.Fatalf("foreign or malformed anchor %s: %+v", malformed, reply)
		}
	}
	b.active.BranchID = "child"
	if reply := fork(`{"sessionId":"s"}`); reply.Error == nil || reply.Error.Code != -32602 || nativeCalls.Load() != 0 {
		t.Fatalf("a child or earlier invalid request reached App Server: %+v, %d", reply, nativeCalls.Load())
	}
	b.active.BranchID = "main"
	reply := fork(params)
	wire, err := json.Marshal(reply.Result)
	var result struct {
		Session mobileSessionItem
	}
	if err != nil || reply.Error != nil || json.Unmarshal(wire, &result) != nil || result.Session.ID != "copy" || result.Session.Title != "Actual copy title" ||
		b.active.SessionID != "s" || nativeCalls.Load() != 3 {
		t.Fatalf("fork lost the authoritative catalog row or switched before the phone: %+v, %s", reply, wire)
	}
	loaded := callMobileControl(t, b, "session.load", `{"sessionId":"copy","includeTarget":true}`)
	if loaded.Error != nil || b.active.v4MobileTarget != (v4MobileTarget{"copy", "main"}) || nativeCalls.Load() != 7 {
		t.Fatalf("fork did not hand off through the existing load path: %+v, %d", loaded, nativeCalls.Load())
	}
}

func TestMobileForkKeepsReadRejectionAndCopyUncertaintyDistinct(t *testing.T) {
	for _, test := range []struct {
		name, resolve, fork, wantKind, wantID string
		wantCalls                             int32
	}{
		{"illegal cut", `{"code":-32602}`, "", "", "", 0},
		{"revoked after resolution", `{"at":7}`, "", "", "", 0},
		{"lost native reply", `{"at":7}`, "", "fork_unknown", "", 1},
		{"created row unavailable", `{"at":7}`, `{"sessionId":"created-id","sequence":9}`, "fork_created", "created-id", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var forks, resolves atomic.Int32
			b := inputTestBusiness(t, newMobileInputStore(t.TempDir(), accountTicket{}), func(request mobileInputTestRequest) string {
				switch request.Method {
				case mobileForkResolve:
					resolves.Add(1)
					return test.resolve
				case "session.fork":
					forks.Add(1)
					return test.fork
				case "session.catalog":
					return `{"sessions":[]}`
				default:
					t.Errorf("unexpected operation: %s", request.Method)
					return ""
				}
			})
			b.active.BranchID, b.active.cwd = "main", t.TempDir()
			b.features.fork = true
			if test.name == "revoked after resolution" {
				b.inputAuthorize = func(context.Context) error {
					if resolves.Load() != 0 {
						return errors.New("revoked during read")
					}
					return nil
				}
			}
			reply := callMobileControl(t, b, "session.fork", `{"sessionId":"s"}`)
			if reply.Result != nil || reply.Error == nil || b.active.SessionID != "s" || forks.Load() != test.wantCalls || resolves.Load() != 1 {
				t.Fatalf("unexpected outcome or fork retry: %+v, forks=%d, resolves=%d", reply, forks.Load(), resolves.Load())
			}
			if test.wantKind == "" {
				if reply.Error.Data != nil {
					t.Fatalf("a pre-write refusal was described as an uncertain copy: %+v", reply.Error)
				}
			} else if reply.Error.Data == nil || *reply.Error.Data != (mobileOperationErrorData{Kind: test.wantKind, SessionID: test.wantID}) {
				t.Fatalf("lost the distinction between an uncertain copy and a known ID: %+v", reply.Error)
			}
		})
	}
}
