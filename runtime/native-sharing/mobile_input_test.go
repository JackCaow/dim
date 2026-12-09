package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

const fixtureInputID = "12345678-8c60-4d54-9000-123456789abc"

type mobileInputTestRequest struct {
	ID     uint64          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func inputTestBusiness(t *testing.T, store mobileInputStore, handle func(mobileInputTestRequest) string) *mobileBusiness {
	t.Helper()
	conn, native := net.Pipe()
	t.Cleanup(func() { _ = conn.Close(); _ = native.Close() })
	backend := mobileBackend{conn: conn, frames: bufio.NewScanner(conn)}
	reader, _ := backend.readFrames(t.Context())
	business := &mobileBusiness{
		reader: reader, writer: json.NewEncoder(conn), closer: conn,
		mobileRead: true, input: &store, inputAuthorize: func(context.Context) error { return nil },
		active: &mobileSubscription{v4MobileTarget: v4MobileTarget{"s", "real-branch"}, input: &store},
	}
	business.directory.call = business.call
	go func() {
		defer native.Close()
		input, output := json.NewDecoder(native), json.NewEncoder(native)
		for {
			var request mobileInputTestRequest
			if input.Decode(&request) != nil {
				return
			}
			result := handle(request)
			if result == "" {
				return
			}
			wire := struct {
				Version string          `json:"jsonrpc"`
				ID      uint64          `json:"id"`
				Result  json.RawMessage `json:"result,omitempty"`
				Error   json.RawMessage `json:"error,omitempty"`
			}{Version: "2.0", ID: request.ID, Result: json.RawMessage(result)}
			if strings.HasPrefix(result, `{"code":`) {
				wire.Result, wire.Error = nil, wire.Result
			}
			if output.Encode(wire) != nil {
				return
			}
		}
	}()
	return business
}

func inputTestCall(t *testing.T, b *mobileBusiness, method, params string) mobileInputReply {
	t.Helper()
	r := b.respond(t.Context(), mobileRequest{Version: "2.0", ID: json.RawMessage(`1`), Method: method, Params: json.RawMessage(params)})
	result, ok := r.Result.(mobileInputReply)
	if !ok || r.Error != nil {
		t.Errorf("%s: %+v", method, r)
	}
	return result
}

func TestMobileInputConcurrentRetryRecoversTheOriginalBranch(t *testing.T) {
	env := accountTicket{AccountID: "owner", ComputerID: "host", ClientDeviceID: "installation", AuthorizedClientID: "grant", Generation: "g1"}
	dir := t.TempDir()
	restore := func(ticket accountTicket) mobileInputStore { return newMobileInputStore(dir, ticket) }
	var submitted atomic.Int32
	var mu sync.Mutex
	var nativeID string
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseSubmit := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseSubmit)
	dispatch := func(request mobileInputTestRequest) string {
		var input v4MobileSubmit
		if json.Unmarshal(request.Params, &input) != nil ||
			input.SessionID != "s" || input.BranchID != "real-branch" || input.UUID == fixtureInputID || input.UUID == "" {
			t.Errorf("wrong original target or unscoped submission %s: %s", request.Method, request.Params)
			return ""
		}
		switch request.Method {
		case "session.submit":
			if submitted.Add(1) != 1 {
				t.Error("dispatched the same intent a second time")
				return ""
			}
			if input.Text != "keep my unsent copy" || input.Mode != "queue" {
				t.Errorf("incorrect actual input: %s", request.Params)
			}
			close(started)
			select {
			case <-release:
			case <-t.Context().Done():
				return ""
			}
			mu.Lock()
			nativeID = input.UUID
			mu.Unlock()
			return ""
		case "session.input_lookup":
			mu.Lock()
			defer mu.Unlock()
			if nativeID == "" {
				return `{"status":"unknown"}`
			}
			if input.UUID != nativeID {
				t.Errorf("lookup used a different native ID: %s", request.Params)
				return ""
			}
			return fmt.Sprintf(`{"status":"accepted","event":{"id":"real-event","type":"input","name":"message","data":{"submission_id":%q}}}`, nativeID)
		default:
			t.Errorf("unexpected native method: %s", request.Method)
			return ""
		}
	}
	first, concurrent := inputTestBusiness(t, restore(env), dispatch), inputTestBusiness(t, restore(env), dispatch)
	params := fmt.Sprintf(`{"target":{"sessionId":"s","branchId":"real-branch"},"clientMessageId":%q,"message":"keep my unsent copy"}`, fixtureInputID)
	status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
	done := make(chan mobileInputReply, 1)
	go func() { done <- inputTestCall(t, first, "session.send_input", params) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first connection did not reach the native submit")
	}
	if reply := inputTestCall(t, concurrent, "session.send_input", params); reply.State != "unknown" || reply.ID != fixtureInputID {
		t.Fatalf("concurrent request did not stay pending: %+v", reply)
	}
	edited := strings.Replace(params, "keep my unsent copy", "different input", 1)
	if reply := inputTestCall(t, concurrent, "session.send_input", edited); reply.State != "conflict" {
		t.Fatalf("same ID accepted a different intent: %+v", reply)
	}
	releaseSubmit()
	if reply := <-done; reply.State != "unknown" {
		t.Fatalf("missing native response was treated as confirmed: %+v", reply)
	}
	reopened := inputTestBusiness(t, restore(env), dispatch)
	want := mobileInputReply{State: "accepted", ID: fixtureInputID, Session: "s", Branch: "real-branch", Event: "real-event"}
	if reply := inputTestCall(t, reopened, "session.send_status", status); reply != want {
		t.Fatalf("lost receipt was not recovered on its original branch: %+v", reply)
	}
	event := v4MobileFact{ID: "real-event", Kind: "user", Text: []string{"keep my unsent copy"}, Sequence: 1, SubmissionID: nativeID}
	now := uint64(1)
	event.Created = &now
	projected, err := reopened.active.project(event)
	if err != nil || projected.Params.(mobileUserNotice).Message.ClientMessageID != fixtureInputID {
		t.Fatalf("live user row did not carry the mobile ID: %+v, %v", projected, err)
	}
	for _, ticket := range []accountTicket{
		{AccountID: env.AccountID, ComputerID: env.ComputerID, ClientDeviceID: env.ClientDeviceID, AuthorizedClientID: env.AuthorizedClientID, Generation: "g2"},
		{AccountID: env.AccountID, ComputerID: env.ComputerID, ClientDeviceID: "other", AuthorizedClientID: "another-grant", Generation: env.Generation},
	} {
		other := inputTestBusiness(t, restore(ticket), func(request mobileInputTestRequest) string {
			t.Errorf("different authorization looked up the original operation: %s", request.Method)
			return ""
		})
		if reply := inputTestCall(t, other, "session.send_status", status); reply.State != "unknown" {
			t.Fatalf("operation escaped scope: %+v", reply)
		}
	}
	entries, err := filepath.Glob(filepath.Join(dir, "rcp-input-v1-*.json"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("operation was not durably reserved once: %v, %v", entries, err)
	}
	disk, err := os.ReadFile(entries[0])
	if err != nil || strings.Contains(string(disk), "keep my unsent copy") || submitted.Load() != 1 {
		t.Fatal("the host retained the draft or dispatched more than once")
	}
}

func TestMobileInputRecoveryIsScopedToTheTicketPolicy(t *testing.T) {
	ticket := accountTicket{AccountID: "owner", ComputerID: "host", ClientDeviceID: "phone", AuthorizedClientID: "grant", Generation: "g1"}
	dir := t.TempDir()
	params := fmt.Sprintf(`{"target":{"sessionId":"s","branchId":"real-branch"},"clientMessageId":%q,"message":"a scoped input"}`, fixtureInputID)
	status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
	var nativeIDs []string
	for i, policy := range []*accountIOSPolicy{
		nil,
		{Name: iosNanoPolicy, Issuer: "https://accounts.example.test", Subject: "owner"},
		{Name: iosStorePolicy, Issuer: "https://accounts.example.test", Subject: "owner"},
	} {
		scope := ticket
		scope.ClientPolicy = policy
		store := newMobileInputStore(dir, scope)
		if policy == nil {
			const prePolicyScope = "6f81b448ef3f9f9cf971fe54929a4b3358c69834c616e8a32658af3727072ca6"
			store = mobileInputStore{dir: dir, scope: prePolicyScope}
		}
		var nativeID string
		business := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
			var submit v4MobileSubmit
			if request.Method != "session.submit" || json.Unmarshal(request.Params, &submit) != nil {
				t.Errorf("unexpected native request for scope %d: %s %s", i, request.Method, request.Params)
				return ""
			}
			nativeID = submit.UUID
			return fmt.Sprintf(`{"event":{"id":%q,"type":"input","name":"message","data":{"submission_id":%q}}}`, fmt.Sprintf("event-%d", i), nativeID)
		})
		if reply := inputTestCall(t, business, "session.send_status", status); reply.State != "unknown" {
			t.Fatalf("scope %d found an operation before accepting its own: %+v", i, reply)
		}
		accepted := inputTestCall(t, business, "session.send_input", params)
		if accepted.State != "accepted" || nativeID == "" || slices.Contains(nativeIDs, nativeID) {
			t.Fatalf("scope %d reused another operation: %+v native ID %q", i, accepted, nativeID)
		}
		nativeIDs = append(nativeIDs, nativeID)
		scope.ID = "replacement-ticket"
		reconnected := inputTestBusiness(t, newMobileInputStore(dir, scope), func(request mobileInputTestRequest) string {
			t.Errorf("reconnecting to scope %d dispatched %s", i, request.Method)
			return ""
		})
		if reply := inputTestCall(t, reconnected, "session.send_status", status); reply != accepted {
			t.Fatalf("scope %d did not recover its own operation: %+v", i, reply)
		}
	}
}

func TestRestrictedMobileInputRecoversTheExecutionDecision(t *testing.T) {
	for _, name := range []string{iosNanoPolicy, iosStorePolicy} {
		t.Run(name, func(t *testing.T) {
			policy := accountIOSPolicy{Name: name, Issuer: "https://accounts.example.test", Subject: "owner"}
			ticket := accountTicket{
				AccountID: "owner", ComputerID: "host", ClientDeviceID: "phone",
				AuthorizedClientID: "grant", Generation: "g1", ClientPolicy: &policy,
			}
			dir := t.TempDir()
			store := newMobileInputStore(dir, ticket)
			nativeID := store.nativeID(uuid.MustParse(fixtureInputID)).String()
			event := fmt.Sprintf(`"event":{"id":"saved","type":"input","name":"message","data":{"submission_id":%q}}`, nativeID)
			eligibility := &accountIOSEligibility{Owner: "credential-epoch/4", ClientPolicy: policy}
			wantLookup := v4MobileInputLookup{v4MobileTarget{"s", "real-branch"}, nativeID}
			var submissions atomic.Int32
			var decided atomic.Bool
			handle := func(request mobileInputTestRequest) string {
				switch request.Method {
				case mobileIOSSubmitMethod:
					var params v4MobileIOSSubmit
					if json.Unmarshal(request.Params, &params) != nil || params.v4MobileInputLookup != wantLookup ||
						params.Policy.Owner != eligibility.Owner || params.Policy.ClientPolicy != policy ||
						params.Text != "keep this draft" || submissions.Add(1) != 1 {
						t.Errorf("invalid or duplicate restricted submission: %s", request.Params)
						return ""
					}
					return "{" + event + "}"
				case "session.input_lookup":
					var params v4MobileInputLookup
					if json.Unmarshal(request.Params, &params) != nil || params != wantLookup {
						t.Errorf("looked up a different input: %s", request.Params)
						return ""
					}
					decision := ""
					if decided.Load() {
						if name == iosStorePolicy {
							decision = `,"executionRejection":"execution_authorization_denied"`
						} else {
							decision = `,"executionAuthorized":true`
						}
					}
					return `{"status":"accepted",` + event + decision + "}"
				default:
					t.Errorf("unexpected method %s", request.Method)
					return ""
				}
			}
			params := fmt.Sprintf(`{"target":{"sessionId":"s","branchId":"real-branch"},"clientMessageId":%q,"message":"keep this draft"}`, fixtureInputID)
			status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
			b := inputTestBusiness(t, store, handle)
			b.eligibility = eligibility
			if got := inputTestCall(t, b, "session.send_input", params); got != (mobileInputReply{State: "unknown", ID: fixtureInputID}) {
				t.Fatalf("saving an input settled its execution: %+v", got)
			}
			decided.Store(true)
			ticket.ID = "new-ticket"
			reconnected := inputTestBusiness(t, newMobileInputStore(dir, ticket), handle)
			reconnected.eligibility = eligibility
			want := mobileInputReply{State: "accepted", ID: fixtureInputID, Session: "s", Branch: "real-branch", Event: "saved"}
			if name == iosStorePolicy {
				want.State, want.Reason = "executionRejected", "execution_authorization_denied"
			}
			if got := inputTestCall(t, reconnected, "session.send_status", status); got != want {
				t.Fatalf("reopened connection lost the execution decision: %+v", got)
			}
			reopened := inputTestBusiness(t, newMobileInputStore(dir, ticket), func(request mobileInputTestRequest) string {
				t.Errorf("settled input reached the App Server: %s", request.Method)
				return ""
			})
			reopened.eligibility = eligibility
			if got := inputTestCall(t, reopened, "session.send_input", params); got != want {
				t.Fatalf("retry lost the terminal execution decision: %+v", got)
			}
		})
	}
}

func TestStoreInputResumesAfterJournaledSubmitLosesTheNativeConnection(t *testing.T) {
	policy := accountIOSPolicy{Name: iosStorePolicy, Issuer: "https://accounts.example.test", Subject: "owner"}
	ticket := accountTicket{
		AccountID: "owner", ComputerID: "host", ClientDeviceID: "phone",
		AuthorizedClientID: "grant", Generation: "g1", ClientPolicy: &policy,
	}
	store := newMobileInputStore(t.TempDir(), ticket)
	id := store.nativeID(uuid.MustParse(fixtureInputID))
	target := v4MobileTarget{SessionID: "s", BranchID: "real-branch"}
	lookup := v4MobileInputLookup{target, id.String()}
	params := fmt.Sprintf(`{"target":{"sessionId":"s","branchId":"real-branch"},"clientMessageId":%q,"message":"restore the original Store text"}`, fixtureInputID)
	status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
	unknown := mobileInputReply{State: "unknown", ID: fixtureInputID}
	accepted := mobileInputReply{State: "accepted", ID: fixtureInputID, Session: "s", Branch: "real-branch", Event: "original-event"}
	event := fmt.Sprintf(`"event":{"id":"original-event","type":"input","name":"message","data":{"submission_id":%q}}`, id)

	original := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		if request.Method != mobileIOSSubmitMethod {
			t.Errorf("unexpected original request: %s", request.Method)
		}
		return ""
	})
	original.eligibility = &accountIOSEligibility{Owner: "epoch/1", ClientPolicy: policy}
	if got := inputTestCall(t, original, "session.send_input", params); got != unknown {
		t.Fatalf("interrupted submit settled unexpectedly: %+v", got)
	}
	if pending, err := store.find(id); err != nil || pending.Phase != inputSubmitting || pending.Target != target {
		t.Fatalf("the original intent was not in the Host journal: %+v, %v", pending, err)
	}

	for _, scenario := range []struct {
		name          string
		lookupResult  string
		changedBranch bool
		revoked       bool
	}{
		{name: "unavailable native lookup", lookupResult: `{"code":-32000,"data":{"appError":"service_reloading"}}`},
		{name: "different active branch", lookupResult: `{"status":"unknown"}`, changedBranch: true},
		{name: "revocation during lookup", lookupResult: `{"status":"unknown"}`, revoked: true},
		{name: "native input awaiting execution authorization", lookupResult: `{"status":"accepted",` + event + "}"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var lookedUp atomic.Bool
			reopened := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
				if request.Method != "session.input_lookup" {
					t.Errorf("the request resubmitted without proof of absence on the original target: %s", request.Method)
					return ""
				}
				lookedUp.Store(true)
				return scenario.lookupResult
			})
			reopened.eligibility = &accountIOSEligibility{Owner: "epoch/2", ClientPolicy: policy}
			reopened.inputAuthorize = func(context.Context) error {
				if scenario.revoked && lookedUp.Load() {
					return errors.New("the authorization was revoked")
				}
				return nil
			}
			if scenario.changedBranch {
				reopened.active.BranchID = "other-branch"
			}
			if got := inputTestCall(t, reopened, "session.send_input", params); got != unknown {
				t.Fatalf("the pending original input settled unexpectedly: %+v", got)
			}
		})
	}

	var submissions atomic.Int32
	recoveryStarted, releaseRecovery := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRecovery) }) }
	t.Cleanup(release)
	reconnected := inputTestBusiness(t, newMobileInputStore(store.dir, ticket), func(request mobileInputTestRequest) string {
		switch request.Method {
		case "session.input_lookup":
			var received v4MobileInputLookup
			if json.Unmarshal(request.Params, &received) != nil || received != lookup {
				t.Errorf("lookup changed the native submission or target: %s", request.Params)
				return ""
			}
			if submissions.Load() == 0 {
				return `{"status":"unknown"}`
			}
			return `{"status":"accepted","executionAuthorized":true,` + event + "}"
		case mobileIOSSubmitMethod:
			var received v4MobileIOSSubmit
			if json.Unmarshal(request.Params, &received) != nil || received.v4MobileInputLookup != lookup ||
				received.Policy.Owner != "epoch/2" || received.Policy.ClientPolicy != policy ||
				received.Text != "restore the original Store text" || submissions.Add(1) != 1 {
				t.Errorf("recovery changed or repeated the authorized native input: %s", request.Params)
				return ""
			}
			close(recoveryStarted)
			select {
			case <-releaseRecovery:
			case <-t.Context().Done():
				return ""
			}
			return "{" + event + "}"
		default:
			t.Errorf("unexpected recovery request: %s", request.Method)
			return ""
		}
	})
	reconnected.eligibility = &accountIOSEligibility{Owner: "epoch/2", ClientPolicy: policy}
	if got := inputTestCall(t, reconnected, "session.send_status", status); got != unknown || submissions.Load() != 0 {
		t.Fatalf("a status request dispatched the input: %+v", got)
	}
	changed := strings.Replace(params, "restore the original Store text", "other text", 1)
	if got := inputTestCall(t, reconnected, "session.send_input", changed); got.State != "conflict" || submissions.Load() != 0 {
		t.Fatalf("the original input UUID accepted another intent: %+v", got)
	}
	recovered := make(chan mobileInputReply, 1)
	go func() { recovered <- inputTestCall(t, reconnected, "session.send_input", params) }()
	select {
	case <-recoveryStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("the original Store input did not resume after reconnection")
	}
	concurrent := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		t.Errorf("concurrent Store recovery reached the App Server: %s", request.Method)
		return ""
	})
	concurrent.eligibility = reconnected.eligibility
	short, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	got, err := concurrent.sendInput(short, json.RawMessage(params))
	cancel()
	if err != nil || got != unknown {
		t.Fatalf("the concurrent replay did not wait for the original recovery: %+v, %v", got, err)
	}
	release()
	if got := <-recovered; got != accepted {
		t.Fatalf("the original Store input did not resume: %+v", got)
	}
	if got := inputTestCall(t, reconnected, "session.send_input", params); got != accepted || submissions.Load() != 1 {
		t.Fatalf("the settled input did not preserve its original receipt: %+v", got)
	}
}

func TestRestrictedMobileFirstInputCreatesWithAnEligibleModel(t *testing.T) {
	ticket := accountTicket{AccountID: "owner", Generation: "g1", ClientPolicy: &accountIOSPolicy{Name: iosNanoPolicy, Issuer: "account", Subject: "owner"}}
	dir := t.TempDir()
	workspace := filepath.Join(dir, "project")
	hash, _ := mobileWorkspaceIdentity(workspace)
	store := newMobileInputStore(dir, ticket)
	nativeID := store.nativeID(uuid.MustParse(fixtureInputID)).String()
	event := fmt.Sprintf(`"event":{"id":"saved","type":"input","name":"message","data":{"submission_id":%q}}`, nativeID)
	var calls atomic.Int32
	b := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		calls.Add(1)
		switch request.Method {
		case mobileModelQuery:
			return `{"models":[{"providerId":"dimcode-api-oauth","providerName":"Official","model":{"id":"denied","name":"Denied"}},{"providerId":"dimcode-api-oauth","providerName":"Official","model":{"id":"allowed","name":"Allowed"}}],"next":null}`
		case "session.create":
			var params v4MobileCreate
			if json.Unmarshal(request.Params, &params) != nil || params.Cwd != workspace || !params.Interactive ||
				params.Model == nil || *params.Model != (v4MobileCreateModel{"dimcode-api-oauth", "allowed"}) {
				t.Errorf("created with a non-eligible model: %s", request.Params)
				return ""
			}
			return `{"sessionId":"created"}`
		case "session.catalog":
			return fmt.Sprintf(`{"sessions":[{"sessionId":"created","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case "session.detach":
			return "{}"
		case "session.attach":
			return fmt.Sprintf(`{"sessionId":"created","cwd":%q,"defaultBranch":{"branchId":"created-branch","sequence":0}}`, workspace)
		case "session.history.mobile":
			return `{"items":[],"through":0,"nextAfter":0,"done":true,"historySource":"live_owner","execution":"idle"}`
		case mobileIOSSubmitMethod:
			var params v4MobileIOSSubmit
			if json.Unmarshal(request.Params, &params) != nil ||
				params.v4MobileInputLookup != (v4MobileInputLookup{v4MobileTarget{"created", "created-branch"}, nativeID}) ||
				params.Policy.ClientPolicy != *ticket.ClientPolicy {
				t.Errorf("first input lost its created target or ticket policy: %s", request.Params)
				return ""
			}
			return "{" + event + "}"
		case "session.input_lookup":
			return `{"status":"accepted","executionAuthorized":true,` + event + "}"
		default:
			t.Errorf("unexpected backend method: %s", request.Method)
			return ""
		}
	})
	b.eligibility = &accountIOSEligibility{
		Owner: "epoch/1", ClientPolicy: *ticket.ClientPolicy,
		ProviderID: "dimcode-api-oauth", AllowedModels: []string{"allowed"},
	}
	b.directory.workspace = map[string]string{hash: workspace}
	params := fmt.Sprintf(`{"target":{"workspaceId":%q,"model":{"providerId":"dimcode-api-oauth","modelId":"denied"}},"clientMessageId":%q,"message":"first"}`, hash, fixtureInputID)
	if reply := inputTestCall(t, b, "session.send_input", params); reply.State != "notWritten" || calls.Load() != 0 {
		t.Fatalf("an ineligible choice reached the backend: %+v", reply)
	}
	params = fmt.Sprintf(`{"target":{"workspaceId":%q},"clientMessageId":%q,"message":"first"}`, hash, fixtureInputID)
	want := mobileInputReply{State: "accepted", ID: fixtureInputID, Session: "created", Branch: "created-branch", Event: "saved"}
	if reply := inputTestCall(t, b, "session.send_input", params); reply != want {
		t.Fatalf("restricted first input did not use the newly created target: %+v", reply)
	}
	before := calls.Load()
	if reply := inputTestCall(t, b, "session.send_input", params); reply != want || calls.Load() != before {
		t.Fatalf("repeating a restricted first input reached the backend: %+v", reply)
	}
}

func TestMobileFirstInputDoesNotRecreateAfterAnInterruptedCreate(t *testing.T) {
	for _, test := range []struct {
		name  string
		known bool
	}{{"lost create receipt", false}, {"known session before first input", true}} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			scope := accountTicket{AccountID: "account", Generation: "g1"}
			workspace := filepath.Join(dir, "project")
			hash, _ := mobileWorkspaceIdentity(workspace)
			var creates atomic.Int32
			dispatch := func(request mobileInputTestRequest) string {
				switch request.Method {
				case "session.create":
					var create v4MobileCreate
					if json.Unmarshal(request.Params, &create) != nil || create.Cwd != workspace || !create.Interactive ||
						create.Model == nil || create.Model.Provider != "native-provider" || create.Model.Model != "model" || creates.Add(1) != 1 {
						t.Errorf("invalid or duplicate create: %s", request.Params)
						return ""
					}
					if test.known {
						return `{"sessionId":"new-session"}`
					}
					return ""
				case "session.catalog":
					return fmt.Sprintf(`{"sessions":[{"sessionId":"new-session","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
				case "session.attach":
					return `{"code":-32602,"message":"fixture denied attach","data":{"appError":"invalid_params"}}`
				default:
					t.Errorf("sent a first input without confirmed attachment: %s", request.Method)
					return ""
				}
			}
			b := inputTestBusiness(t, newMobileInputStore(dir, scope), dispatch)
			b.directory.workspace = map[string]string{hash: workspace}
			params := fmt.Sprintf(`{"target":{"workspaceId":%q,"model":{"providerId":"native-provider","modelId":"model"}},"clientMessageId":%q,"message":"first"}`, hash, fixtureInputID)
			status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
			want := mobileInputReply{State: "unknown", ID: fixtureInputID}
			if test.known {
				want.State, want.Session, want.Input = "created", "new-session", "notSubmitted"
			}
			if reply := inputTestCall(t, b, "session.send_input", params); reply != want {
				t.Fatalf("first input lost the distinction between creation and submission: %+v", reply)
			}
			reopened := inputTestBusiness(t, newMobileInputStore(dir, scope), dispatch)
			for method, body := range map[string]string{"session.send_input": params, "session.send_status": status} {
				if reply := inputTestCall(t, reopened, method, body); reply != want {
					t.Fatalf("%s did not recover the original creation outcome: %+v", method, reply)
				}
			}
			if creates.Load() != 1 {
				t.Fatal("the original intent was created more than once")
			}
		})
	}
}

func TestMobileInputCanRetryAfterAnExplicitPreWriteRejection(t *testing.T) {
	dir := t.TempDir()
	scope := accountTicket{AccountID: "owner", ComputerID: "host", ClientDeviceID: "phone", Generation: "g1"}
	var dispatches atomic.Int32
	respond := func(request mobileInputTestRequest) string {
		var input v4MobileSubmit
		if request.Method != "session.submit" || json.Unmarshal(request.Params, &input) != nil ||
			input.SessionID != "s" || input.BranchID != "real-branch" || input.UUID == "" {
			t.Errorf("unexpected native request: %s %s", request.Method, request.Params)
			return ""
		}
		if dispatches.Add(1) == 1 {
			return `{"code":-32000,"message":"a private hook detail","data":{"appError":"input_blocked"}}`
		}
		return fmt.Sprintf(`{"event":{"id":"accepted-after-retry","type":"input","name":"message","data":{"submission_id":%q}}}`, input.UUID)
	}
	params := fmt.Sprintf(`{"target":{"sessionId":"s","branchId":"real-branch"},"clientMessageId":%q,"message":"same intent"}`, fixtureInputID)
	status := fmt.Sprintf(`{"clientMessageId":%q}`, fixtureInputID)
	original := inputTestBusiness(t, newMobileInputStore(dir, scope), respond)
	want := mobileInputReply{State: "notWritten", ID: fixtureInputID, Reason: "input_blocked"}
	if reply := inputTestCall(t, original, "session.send_input", params); reply != want {
		t.Fatalf("pre-write rejection was reported incorrectly: %+v", reply)
	}
	reopened := inputTestBusiness(t, newMobileInputStore(dir, scope), respond)
	if reply := inputTestCall(t, reopened, "session.send_status", status); reply != want || dispatches.Load() != 1 {
		t.Fatalf("status reissued a rejected input: %+v", reply)
	}
	if reply := inputTestCall(t, reopened, "session.send_input", params); reply.State != "accepted" ||
		reply.Event != "accepted-after-retry" || dispatches.Load() != 2 {
		t.Fatalf("explicit retry could not settle the same input: %+v", reply)
	}
}
