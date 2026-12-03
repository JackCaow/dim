package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// These fixtures were produced with GitLab's Node crypto derivation and frame format.
const mobileFixtureKey = "a19dde73038ab80466273b48977b2dad48cb17b79e2b02c7500a17153b17e1dd"
const mobileFixturePing = "0000000c000102030405060708090a0b583de33ae8025d8a06855837767ebf5d4e3e99c5108339fe409d80c955b58961cfa47f0c81146363010cf0cdec3b24eeb8a4a549d11e24d3d2e789ecf1a009fa666c0d1a8c4c3f20"
const mobileFixturePair = `{"jsonrpc":"2.0","id":0,"method":"rcp.pair","params":{"publicKey":"D6poTtKIZ7l/Smot7l34zpdOdrcBjj8iocTPJnhXDyA=","capabilities":["input_accepted_v1","host_message_chunks_v1"]}}`

func TestAccountRelayAddressUsesTicketScheme(t *testing.T) {
	for _, test := range []struct {
		address string
		want    string
	}{
		{"https://relay.example.test/base", "wss://relay.example.test/base/connect/ticket?role=daemon&ticket=ticket"},
		{"wss://relay.example.test", "wss://relay.example.test/connect/ticket?role=daemon&ticket=ticket"},
		{"http://127.0.0.1:8080", "ws://127.0.0.1:8080/connect/ticket?role=daemon&ticket=ticket"},
		{"http://relay.example.test", ""},
		{"https://relay.example.test/base?query=1", ""},
		{"https://user:password@relay.example.test", ""},
	} {
		got, err := (accountTicket{ID: "ticket", Relay: test.address}).relayAddress("daemon")
		if got != test.want || (err == nil) != (test.want != "") {
			t.Errorf("relay address %q: %q, %v", test.address, got, err)
		}
	}
}

func TestMobileRelayTicketHandshake(t *testing.T) {
	for _, name := range []string{"paired", iosNanoPolicy, iosStorePolicy, "updated unrestricted", "updated unrestricted on older backend", "updated Nano", "updated Store on older backend", "ineligible after hello", "incomplete restricted App Server", "other key", "invalid encryption", "non-ping first request", "revoked", "incompatible App Server", "re-paired during hello", "cancelled during final authorization"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			mounted := make(chan *websocket.Conn, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/relay/connect/fixed-mobile-ticket" || r.URL.Query().Get("role") != "daemon" || r.URL.Query().Get("ticket") != "fixed-mobile-ticket" {
					t.Error("relay did not mount the daemon role for the ticket")
					http.NotFound(w, r)
					return
				}
				upgrader := websocket.Upgrader{}
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				mounted <- ws
			}))
			defer server.Close()
			host, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{17}, 32))
			if err != nil {
				t.Fatal(err)
			}
			phone, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{34}, 32))
			if err != nil {
				t.Fatal(err)
			}
			ticket := accountTicket{ID: "fixed-mobile-ticket", AccountID: "owner", ComputerID: "computer", AuthorizedClientID: "grant", ClientDeviceID: "installation", Generation: "g2", ClientKey: phone.PublicKey().Bytes(), HostKey: host.PublicKey().Bytes(), Relay: "ws" + strings.TrimPrefix(server.URL, "http") + "/relay", ExpiresAt: time.Now().Add(5 * time.Second)}
			updated := name == "updated Nano" || name == "updated Store on older backend"
			unrestrictedControls := strings.HasPrefix(name, "updated unrestricted")
			approvals := name == "updated unrestricted"
			iosBackend := knownIOSPolicy(name) || name == "updated Nano"
			iosRead := knownIOSPolicy(name) || updated
			nativeRead := iosRead || unrestrictedControls
			restricted := iosRead || name == "ineligible after hello" || name == "incomplete restricted App Server"
			var checkPolicy mobilePolicyCheck
			var policyRevoked atomic.Bool
			if restricted {
				policy := name
				if !knownIOSPolicy(policy) {
					policy = iosStorePolicy
				}
				if name == "updated Nano" {
					policy = iosNanoPolicy
				}
				ticket.ClientPolicy = &accountIOSPolicy{Name: policy, Issuer: "https://accounts.example.test", Subject: "owner"}
				checkPolicy = func(context.Context) (accountIOSEligibility, error) {
					if name == "ineligible after hello" || policyRevoked.Load() {
						return accountIOSEligibility{}, errIOSMobilePolicy
					}
					return accountIOSEligibility{Owner: "epoch/1", ClientPolicy: *ticket.ClientPolicy, ProviderID: "dimcode-api-oauth", AllowedModels: []string{"m1"}}, nil
				}
			}
			paired := name == "paired" || nativeRead
			receiver, err := mountMobileRelay(ctx, ticket, host)
			if err != nil {
				t.Fatal(err)
			}
			if restricted || unrestrictedControls {
				store := newMobileInputStore(t.TempDir(), ticket)
				receiver.input = &store
				receiver.inputAuthorize = func(context.Context) error { return nil }
			}
			defer receiver.socket.Close()
			ws := <-mounted
			defer ws.Close()
			ws.SetReadDeadline(ticket.ExpiresAt)
			ws.SetWriteDeadline(ticket.ExpiresAt)
			block, err := aes.NewCipher(mobileHex(t, mobileFixtureKey))
			if err != nil {
				t.Fatal(err)
			}
			key, err := cipher.NewGCM(block)
			if err != nil {
				t.Fatal(err)
			}
			read := func() string {
				t.Helper()
				kind, frame, err := ws.ReadMessage()
				if err != nil {
					t.Fatal(err)
				}
				if kind != websocket.BinaryMessage || len(frame) < 32 || !bytes.Equal(frame[:4], []byte{0, 0, 0, 12}) {
					t.Fatal("expected an encrypted RCP frame")
				}
				plaintext, err := key.Open(nil, frame[4:16], frame[16:], nil)
				if err != nil {
					t.Fatal(err)
				}
				return string(plaintext)
			}
			var checked, opened, promoted atomic.Int32
			var rePaired atomic.Bool
			closed := make(chan error, 1)
			backendClosed := make(chan error, 1)
			catalogReached := make(chan struct{})
			releaseCatalog := make(chan struct{})
			helloStarted, finishHello, finalAuthorization := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go func() {
				closed <- receiver.serve(ctx, func(check context.Context) error {
					attempt := checked.Add(1)
					if name == "revoked" || rePaired.Load() {
						return errors.New("grant no longer current")
					}
					if name == "cancelled during final authorization" && attempt == 2 {
						close(finalAuthorization)
						<-check.Done()
					}
					return nil
				}, checkPolicy, func(context.Context) (io.ReadWriteCloser, error) {
					opened.Add(1)
					// Each mount starts its own local App Server connection.
					local, app := net.Pipe()
					go mobileFixtureBackend(t, app, name, nativeRead, iosBackend, backendClosed, func() {
						if name == "re-paired during hello" {
							close(helloStarted)
							select {
							case <-finishHello:
							case <-ctx.Done():
							}
						}
					}, func() {
						close(catalogReached)
						select {
						case <-releaseCatalog:
						case <-ctx.Done():
						}
					})
					return local, nil
				}, func(firstPing func() error) error {
					if err := firstPing(); err != nil {
						return err
					}
					promoted.Add(1)
					return nil
				})
			}()

			pair := mobileFixturePair
			if updated {
				pair = strings.Replace(pair, `"input_accepted_v1"`, `"input_accepted_v1","ios_execution_policy_v1","history_resume_v1","worktree_group_read_v1","catalog_merge_v1","session_cancel_v1","session_steer_v1","approval_withdraw_v1","question_replay_v1","session_fork_v1","session_fork_anchor_v1","session_set_model_v1","context_usage_v1"`, 1)
			} else if unrestrictedControls {
				pair = strings.Replace(pair, `"input_accepted_v1"`, `"input_accepted_v1","session_cancel_v1","session_steer_v1","approval_withdraw_v1","question_replay_v1","session_fork_v1","session_fork_anchor_v1","session_set_model_v1","context_usage_v1"`, 1)
			}
			if updated || unrestrictedControls {
				pair = strings.Replace(pair, `"input_accepted_v1"`, `"input_accepted_v1","attachment_slot_resume_v1"`, 1)
			}
			if name == "other key" {
				pair = strings.Replace(pair, "D6po", "A6po", 1)
			}
			if err := ws.WriteMessage(websocket.TextMessage, []byte(pair)); err != nil {
				t.Fatal(err)
			}
			if name != "other key" {
				want := `{"jsonrpc":"2.0","id":0,"result":{"ok":true}}`
				if updated {
					want = `{"jsonrpc":"2.0","id":0,"result":{"ok":true,"capabilities":["input_accepted_v1","ios_execution_policy_v1","history_resume_v1","worktree_group_read_v1","catalog_merge_v1","session_cancel_v1","context_usage_v1"]}}`
				} else if unrestrictedControls {
					want = `{"jsonrpc":"2.0","id":0,"result":{"ok":true,"capabilities":["input_accepted_v1","session_cancel_v1","session_steer_v1","approval_withdraw_v1","question_replay_v1","session_fork_v1","session_fork_anchor_v1","session_set_model_v1","context_usage_v1","attachment_slot_resume_v1"]}}`
				}
				if reply := read(); reply != want {
					t.Fatalf("unexpected pair reply %s", reply)
				}
				if name == "paired" {
					if err := ws.WriteMessage(websocket.TextMessage, []byte(pair)); err != nil {
						t.Fatal(err)
					}
					if reply := read(); reply != `{"jsonrpc":"2.0","id":0,"result":{"ok":true}}` {
						t.Fatalf("unexpected pair retry reply %s", reply)
					}
				}
				if checked.Load() != 0 || opened.Load() != 0 {
					t.Fatal("pairing text alone opened a business connection")
				}
				ping := mobileHex(t, mobileFixturePing)
				if name == "invalid encryption" {
					ping[len(ping)-1] ^= 1
				}
				if name == "non-ping first request" {
					prefix := []byte{0, 0, 0, 12, 0x11, 0x22, 0x33, 0x44, 0, 0, 0, 0, 0, 0, 0, 0}
					ping = key.Seal(prefix, prefix[4:], []byte(`{"jsonrpc":"2.0","id":3,"method":"session.send_input","params":{}}`), nil)
				}
				if err := ws.WriteMessage(websocket.BinaryMessage, ping); err != nil {
					t.Fatal(err)
				}
			}
			switch name {
			case "re-paired during hello":
				select {
				case <-helloStarted:
				case <-ctx.Done():
					t.Fatal("App Server hello did not start")
				}
				rePaired.Store(true)
				close(finishHello)
			case "cancelled during final authorization":
				select {
				case <-finalAuthorization:
				case <-ctx.Done():
					t.Fatal("the host did not recheck authorization after hello")
				}
				cancel()
			}
			if paired {
				writable := unrestrictedControls || updated && iosBackend
				var ping struct {
					ID     int
					Result struct {
						OK              bool
						HostTimeMs      int64
						ProtocolVersion int
						Capabilities    []string
					}
				}
				wantFeatures := mobileCapabilities{
					history: name == "updated Nano", groupWorktrees: name == "updated Nano", mergeCatalog: updated,
					cancel: unrestrictedControls || name == "updated Nano", steer: unrestrictedControls,
					approvals: approvals, questions: approvals, fork: approvals, forkAnchor: approvals,
					modelSelect: approvals, contextUsage: approvals || name == "updated Nano",
					attachments: approvals,
				}
				if err := json.Unmarshal([]byte(read()), &ping); err != nil || ping.ID != 3 || !ping.Result.OK || ping.Result.HostTimeMs <= 0 || ping.Result.ProtocolVersion != 2 || !slices.Equal(ping.Result.Capabilities, mobileBusinessPing(nativeRead, writable, restricted, wantFeatures).Capabilities) {
					t.Fatalf("unexpected authenticated ping: %+v %v", ping, err)
				}
				prefix := []byte{0, 0, 0, 12, 0x11, 0x22, 0x33, 0x44, 0, 0, 0, 0, 0, 0, 0, 0}
				frame := key.Seal(prefix, prefix[4:], []byte(`{"jsonrpc":"2.0","id":"write","method":"session.send_input","params":{}}`), nil)
				if err := ws.WriteMessage(websocket.BinaryMessage, frame); err != nil {
					t.Fatal(err)
				}
				var write mobileResponse
				code := -32601
				if writable {
					code = -32602
				}
				if err := json.Unmarshal([]byte(read()), &write); err != nil || write.Error == nil || write.Error.Code != code {
					t.Fatalf("unexpected malformed send reply: %+v %v", write, err)
				}
				send := func(id byte, method string, params string) {
					t.Helper()
					prefix[15] = id
					body := fmt.Appendf(nil, `{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params)
					frame := key.Seal(prefix, prefix[4:], body, nil)
					if err := ws.WriteMessage(websocket.BinaryMessage, frame); err != nil {
						t.Fatal(err)
					}
				}
				call := func(id byte, method string, params string) []byte {
					send(id, method, params)
					return []byte(read())
				}
				for _, control := range []struct {
					id     byte
					method string
					code   int
					text   string
				}{
					{16, "session.cancel", -32601, "Method not found"},
					{17, "session.steer", -32602, "read-only"},
					{34, "attachment.upload", -32601, "Method not found"},
				} {
					if control.method == "session.cancel" && wantFeatures.cancel || control.method == "session.steer" && wantFeatures.steer {
						control.code, control.text = -32602, errMobileControlTarget.Error()
					}
					if control.method == "attachment.upload" && wantFeatures.attachments {
						control.code, control.text = -32602, errMobileAttachmentParams.Error()
					}
					var rejection mobileResponse
					params := `{"sessionId":"session-fixture"}`
					if control.method == "session.steer" {
						params = `{"sessionId":"session-fixture","clientMessageId":"fixture-message","message":"keep this draft"}`
					}
					if err := json.Unmarshal(call(control.id, control.method, params), &rejection); err != nil || rejection.Result != nil ||
						rejection.Error == nil || rejection.Error.Code != control.code || !strings.Contains(rejection.Error.Message, control.text) {
						t.Fatalf("encrypted %s: %+v %v", control.method, rejection, err)
					}
				}
				for _, check := range []struct {
					id             byte
					method, params string
					enabled        bool
				}{
					{27, "session.set_model", `{"sessionId":"session-fixture","branchId":"main","providerId":"dimcode-api-oauth","modelId":"m1"}`, wantFeatures.modelSelect},
					{28, "session.context_usage", `{"sessionId":"session-fixture"}`, wantFeatures.contextUsage},
					{29, "session.set_reasoning_effort", `{"sessionId":"session-fixture","providerId":"dimcode-api-oauth","modelId":"m1","effort":"high"}`, false},
					{30, "session.set_service_tier", `{"sessionId":"session-fixture","providerId":"dimcode-api-oauth","modelId":"m1"}`, false},
				} {
					code := -32601
					if check.enabled {
						code = -32602
					}
					var rejection mobileResponse
					if wire := call(check.id, check.method, check.params); json.Unmarshal(wire, &rejection) != nil ||
						rejection.Result != nil || rejection.Error == nil || rejection.Error.Code != code {
						t.Fatalf("unexpected model control before attach: %s", wire)
					}
				}
				var workspaces struct {
					ID     int
					Result mobileWorkspaceList
				}
				if err := json.Unmarshal(call(4, "workspace.list", `{"includeTerminalSessions":true}`), &workspaces); err != nil || workspaces.ID != 4 || len(workspaces.Result.Workspaces) != 1 {
					t.Fatalf("encrypted workspace list: %+v %v", workspaces, err)
				}
				root := workspaces.Result.Workspaces[0]
				if restricted && !writable {
					const id = "a6a285e6-2b40-4cd8-88f5-a64fce7d9e8e"
					for i, statement := range []struct{ method, params string }{
						{"session.send_input", fmt.Sprintf(`{"clientMessageId":%q,"message":"keep this draft","target":{"workspaceId":%q}}`, id, root.ID)},
						{"session.send_status", fmt.Sprintf(`{"clientMessageId":%q}`, id)},
					} {
						var rejected mobileResponse
						if err := json.Unmarshal(call(byte(14+i), statement.method, statement.params), &rejected); err != nil ||
							rejected.Error == nil || rejected.Error.Code != -32601 || rejected.Result != nil {
							t.Fatalf("restricted %s reached the write profile: %+v %v", statement.method, rejected, err)
						}
					}
				}
				var sessions struct {
					ID     int
					Result mobileSessionList
				}
				params := fmt.Sprintf(`{"workspaceRootHash":%q}`, root.RootHash)
				send(5, "session.list", params)
				select {
				case <-catalogReached:
				case <-ctx.Done():
					t.Fatal("encrypted catalog request did not reach the backend")
				}
				var activePing struct {
					ID     int
					Result mobilePing
				}
				if err := json.Unmarshal(call(11, "rcp.ping", `{}`), &activePing); err != nil || activePing.ID != 11 || !activePing.Result.OK ||
					!slices.Equal(activePing.Result.Capabilities, ping.Result.Capabilities) {
					t.Fatalf("ping blocked behind backend catalog: %+v %v", activePing, err)
				}
				close(releaseCatalog)
				if err := json.Unmarshal([]byte(read()), &sessions); err != nil || sessions.ID != 5 || len(sessions.Result.Sessions) != 1 ||
					sessions.Result.Sessions[0].ID != "session-fixture" || sessions.Result.Sessions[0].RootHash != root.RootHash {
					t.Fatalf("encrypted scoped session list: %+v %v", sessions, err)
				}
				modelParams := fmt.Sprintf(`{"projectId":%q,"workspaceRootHash":%q,"endpointId":"native-computer","refresh":true}`, "native-computer:"+root.ID, root.RootHash)
				modelWire := call(11, "model.list", modelParams)
				var models struct {
					ID     int
					Result mobileModelList
				}
				if err := json.Unmarshal(modelWire, &models); err != nil || models.ID != 11 || bytes.Contains(modelWire, []byte("owner-only")) {
					t.Fatalf("encrypted model catalog: %+v %v", models, err)
				}
				if restricted {
					if len(models.Result.Providers) != 1 || models.Result.Providers[0].ID != "dimcode-api-oauth" ||
						!slices.Equal(models.Result.Providers[0].EnabledModelIDs, []string{"m1"}) {
						t.Fatalf("restricted catalog exposed an unentitled model or provider: %+v", models)
					}
				} else if len(models.Result.Providers) != 2 || !slices.Equal(models.Result.Providers[0].EnabledModelIDs, []string{"m1", "m2"}) {
					t.Fatalf("unrestricted catalog lost provider or model rows: %+v", models)
				}
				var wrongWorkspace mobileResponse
				if err := json.Unmarshal(call(12, "model.list", `{"workspaceRoot":"/owner-only"}`), &wrongWorkspace); err != nil ||
					wrongWorkspace.Error == nil || wrongWorkspace.Error.Code != -32602 {
					t.Fatalf("accepted a phone-supplied host path: %+v %v", wrongWorkspace, err)
				}
				for i, params := range []string{`{"cursor":"owner-native-cursor"}`, `{"workspaceRootHash":null}`, `{"workspaceRootHash":""}`} {
					var rejection mobileResponse
					if err := json.Unmarshal(call(byte(8+i), "session.list", params), &rejection); err != nil ||
						rejection.Error == nil || rejection.Error.Code != -32602 || rejection.Result != nil {
						t.Fatalf("invalid scope reached the encrypted directory: %+v %v", rejection, err)
					}
				}
				for i, method := range []string{"submit", "session.create_and_submit"} {
					var rejection mobileResponse
					if err := json.Unmarshal(call(byte(6+i), method, `{"message":"keep this draft"}`), &rejection); err != nil ||
						rejection.Error == nil || rejection.Error.Code != -32602 || !strings.Contains(rejection.Error.Message, "read-only") {
						t.Fatalf("%s response did not confirm a pre-write rejection: %+v %v", method, rejection, err)
					}
				}
				const approve = `{"sessionId":"session-fixture","requestId":"[\"session-fixture\",\"main\",\"approval\",\"ask-fixture\"]","decision":"allow"}`
				if approvals {
					if response := call(18, "session.load", `{"sessionId":"session-fixture"}`); !bytes.Contains(response, []byte(`"messages":[]`)) {
						t.Fatalf("session.load did not precede approval replay: %s", response)
					}
					if replay := read(); !strings.Contains(replay, `"method":"event/permission:requested"`) || !strings.Contains(replay, `\"main\",\"approval\",\"ask-fixture\"`) {
						t.Fatalf("missing encrypted approval replay: %s", replay)
					}
					const selected = `{"sessionId":"session-fixture","branchId":"main","providerId":"dimcode-api-oauth","modelId":"m1"}`
					if response := string(call(31, "session.set_model", selected)); response != `{"jsonrpc":"2.0","id":31,"result":{"ok":true}}` {
						t.Fatalf("native model adoption was not acknowledged: %s", response)
					}
					if response := string(call(32, "session.context_usage", `{"sessionId":"session-fixture"}`)); response != `{"jsonrpc":"2.0","id":32,"result":{"sessionId":"session-fixture","snapshot":{"providerId":"dimcode-api-oauth","modelId":"m1","usedTokens":75,"contextWindowTokens":10000,"estimated":true}}}` {
						t.Fatalf("usage did not identify the adopted model: %s", response)
					}
					if response := call(33, "model.list", `{"sessionId":"session-fixture"}`); !bytes.Contains(response, []byte(`"selection":{"providerId":"dimcode-api-oauth","modelId":"m1"}`)) {
						t.Fatalf("session model list did not expose the adopted model: %s", response)
					}
					if response := string(call(19, "permission_response", approve)); response != `{"jsonrpc":"2.0","id":19,"result":{"ok":true}}` {
						t.Fatalf("native approval was not acknowledged: %s", response)
					}
					if resolution := read(); !strings.Contains(resolution, `"method":"event/permission:resolved"`) || !strings.Contains(resolution, `"decision":"allow"`) {
						t.Fatalf("missing encrypted approval resolution: %s", resolution)
					}
					if response := call(20, "session.load", `{"sessionId":"session-fixture"}`); !bytes.Contains(response, []byte(`"messages":[]`)) {
						t.Fatalf("reattach failed: %s", response)
					}
					var final mobileResponse
					if wire := call(21, "permission_response", approve); json.Unmarshal(wire, &final) != nil || string(final.ID) != "21" || final.Result != nil || final.Error == nil || final.Error.Message != errMobileApprovalMissing.Error() {
						t.Fatalf("reattach restored a stale card instead of starting from current pending state: %s", wire)
					}
				} else {
					var rejected mobileResponse
					if wire := call(18, "permission_response", approve); json.Unmarshal(wire, &rejected) != nil || rejected.Result != nil || rejected.Error == nil || rejected.Error.Code != -32601 {
						t.Fatalf("unnegotiated approval reached the backend: %s", wire)
					}
				}
				var ask mobileResponse
				if wire := call(22, "ask_cancel", `{"sessionId":"session-fixture","askId":"unseen"}`); json.Unmarshal(wire, &ask) != nil || ask.Result != nil || ask.Error == nil ||
					(!approvals && ask.Error.Code != -32601) || (approvals && ask.Error.Message != errMobileQuestionMissing.Error()) {
					t.Fatalf("question command crossed its capability or pending card: %s", wire)
				}
				if approvals {
					var fork struct {
						Result struct{ Session mobileSessionItem }
						Error  *mobileError
					}
					if wire := call(23, "session.fork", `{"sessionId":"session-fixture"}`); json.Unmarshal(wire, &fork) != nil || fork.Error != nil ||
						fork.Result.Session.ID != "fork-fixture" || fork.Result.Session.Title != "Fixture copy" {
						t.Fatalf("encrypted fork lost the actual catalog row: %s", wire)
					}
					if wire := call(24, "session.load", `{"sessionId":"fork-fixture","includeTarget":true}`); !bytes.Contains(wire, []byte(`"id":"fork-fixture"`)) || !bytes.Contains(wire, []byte(`"branchId":"main"`)) {
						t.Fatalf("explicit load did not attach the encrypted fork: %s", wire)
					}
					var stale mobileResponse
					if wire := call(25, "session.fork", `{"sessionId":"session-fixture"}`); json.Unmarshal(wire, &stale) != nil || stale.Error == nil || stale.Error.Code != -32602 {
						t.Fatalf("original root still accepted commands after the handoff: %s", wire)
					}
				} else {
					var fork mobileResponse
					if wire := call(23, "session.fork", `{"sessionId":"session-fixture"}`); json.Unmarshal(wire, &fork) != nil || fork.Result != nil || fork.Error == nil || fork.Error.Code != -32601 {
						t.Fatalf("fork command reached App Server before negotiation: %s", wire)
					}
				}
				if restricted {
					policyRevoked.Store(true)
					send(15, "workspace.list", `{}`)
				} else {
					cancel()
				}
			}
			if !paired || restricted {
				ws.SetReadDeadline(time.Now().Add(time.Second))
				_, _, err := ws.ReadMessage()
				var timeout net.Error
				if err == nil || errors.As(err, &timeout) && timeout.Timeout() {
					t.Fatalf("a failed handshake did not close the link: %v", err)
				}
			}
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("relay did not close after cancellation or unsuccessful admission")
			}
			wantChecked, wantOpened := int32(0), int32(0)
			switch name {
			case "paired", iosNanoPolicy, iosStorePolicy, "updated unrestricted", "updated unrestricted on older backend", "updated Nano", "updated Store on older backend",
				"ineligible after hello", "incomplete restricted App Server", "re-paired during hello", "cancelled during final authorization":
				wantOpened = 1
				wantChecked = 2
			case "incompatible App Server":
				wantOpened = 1
				wantChecked = 1
			case "revoked":
				wantChecked = 1
			}
			if checked.Load() != wantChecked || opened.Load() != wantOpened || (promoted.Load() == 1) != paired {
				t.Fatal("unexpected grant or App Server access")
			}
			if wantOpened != 0 {
				select {
				case err := <-backendClosed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("relay did not release its App Server connection")
				}
			}
		})
	}
}

func mobileHex(t *testing.T, value string) []byte {
	t.Helper()
	data, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func mobileFixtureBackend(t *testing.T, conn net.Conn, name string, nativeRead, iosInput bool, closed chan<- error, duringHello, duringCatalog func()) {
	t.Helper()
	defer conn.Close()
	decoder := json.NewDecoder(conn)
	var hello struct {
		ID     int
		Method string
		Params struct {
			ProtocolVersion int
			ClientKind      string
		}
	}
	if err := decoder.Decode(&hello); err != nil || hello.ID != 1 || hello.Method != "hello" || hello.Params.ProtocolVersion != 4 || hello.Params.ClientKind != "other" {
		closed <- errors.New("expected a separate App Server v4 hello")
		return
	}
	duringHello()
	reply := `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":4,"instanceId":"local","features":["provider.models.query"]}}`
	if nativeRead || name == "ineligible after hello" {
		reply = strings.Replace(reply, `["provider.models.query"]`, `["provider.models.query","session.history.mobile","session.catalog","session.catalog.sessionIds","session.workspace.summaries","session.attach.expectedCwd"]`, 1)
	}
	if nativeRead {
		reply = strings.Replace(reply, `"session.attach.expectedCwd"]`, `"session.attach.expectedCwd","session.create","session.submit","session.input_lookup"]`, 1)
	}
	if name == "updated unrestricted" || name == "updated Nano" {
		reply = strings.Replace(reply, `"session.create"`, `"session.create","native.uploadSessionFile"`, 1)
	}
	if iosInput {
		reply = strings.Replace(reply, `"session.input_lookup"]`, `"session.input_lookup","session.submit.ios"]`, 1)
	}
	if name == "updated Nano" {
		reply = strings.Replace(reply, `"session.submit.ios"]`, `"session.submit.ios","session.history.mobile.forward","worktree.list","session.catalog.workspaces"]`, 1)
	}
	if name == "updated Nano" || strings.HasPrefix(name, "updated unrestricted") {
		reply = strings.Replace(reply, `"session.input_lookup"`, `"session.input_lookup","session.stop","session.fork"`, 1)
	}
	if name == "updated Nano" || name == "updated unrestricted" {
		reply = strings.Replace(reply, `"session.stop"`, `"session.stop","session.attach.mobile.approvals","session.attach.mobile.questions","session.fork.resolve","session.model.get","session.model.update","session.methods"`, 1)
	}
	if name == "incompatible App Server" {
		reply = strings.Replace(reply, `"protocolVersion":4`, `"protocolVersion":3`, 1)
	}
	if _, err := conn.Write([]byte(reply + "\n")); err != nil {
		closed <- err
		return
	}
	workspace, err := filepath.Abs("fixture-project")
	if err != nil {
		closed <- err
		return
	}
	paired := name == "paired" || nativeRead
	directoryOffset := 0
	if name == "updated Nano" {
		directoryOffset = 1
	}
	const approvalRequest = `{"jsonrpc":"2.0","method":"approval.request","params":{"sessionId":"session-fixture","branchId":"main","requestId":"ask-fixture","call":{"name":"echo","input":{}},"reason":"Approve example"}}`
	var approvalSettled, forked bool
	for {
		var request struct {
			ID     int
			Method string
			Params struct {
				Cwd            string
				ExpectedCwd    string
				SelectableOnly bool
				Limit          int
				After          *mobileModelTarget
				SessionIDs     []string
				SessionID      string
				BranchID       string
				ProviderID     string
				ModelID        string
				Through        *uint64
				RequestID      string
				Decision       string
				Mobile         bool
				At             *uint64
			}
		}
		if err := decoder.Decode(&request); err != nil {
			closed <- nil
			return
		}
		var result string
		switch {
		case name == "updated Nano" && request.Method == "worktree.list" && request.ID == 2:
			result = `{"worktrees":[]}`
		case paired && request.Method == "session.workspace.summaries" && request.ID == 2+directoryOffset:
			result = fmt.Sprintf(`{"workspaces":[{"cwd":%q,"nonAcpSessionCount":1}]}`, workspace)
		case paired && request.Method == "session.catalog" && request.ID == 3+directoryOffset && request.Params.Cwd == workspace:
			duringCatalog()
			result = fmt.Sprintf(`{"sessions":[{"sessionId":"session-fixture","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case paired && request.Method == mobileModelQuery && request.Params.SelectableOnly && request.Params.Limit == 128 && request.ID == 4+directoryOffset && request.Params.After == nil:
			result = `{"models":[{"providerId":"dimcode-api-oauth","providerName":"Fixture","model":{"id":"m1","name":"Model 1","config":{"internal":"owner-only"}}}],"next":{"providerId":"dimcode-api-oauth","modelId":"m1"}}`
		case paired && request.Method == mobileModelQuery && request.Params.SelectableOnly && request.Params.Limit == 128 && request.ID == 5+directoryOffset &&
			request.Params.After != nil && *request.Params.After == (mobileModelTarget{"dimcode-api-oauth", "m1"}):
			result = `{"models":[{"providerId":"dimcode-api-oauth","providerName":"Fixture","model":{"id":"m2","name":"Model 2"}},{"providerId":"other","providerName":"Other","model":{"id":"m1","name":"Other 1"}}],"next":null}`
		case name == "updated unrestricted" && request.Method == "session.catalog" && slices.Equal(request.Params.SessionIDs, []string{"session-fixture"}):
			result = fmt.Sprintf(`{"sessions":[{"sessionId":"session-fixture","cwd":%q,"createdAt":1720000000000,"updatedAt":1720000000000,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case name == "updated unrestricted" && request.Method == "session.attach" && request.Params.SessionID == "session-fixture" && request.Params.Mobile:
			if approvalSettled {
				if _, err := fmt.Fprintln(conn, approvalRequest); err != nil {
					closed <- err
					return
				}
			}
			result = fmt.Sprintf(`{"sessionId":"session-fixture","cwd":%q,"defaultBranch":{"branchId":"main","sequence":29}}`, workspace)
		case name == "updated unrestricted" && request.Method == "session.history.mobile" && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main":
			if !approvalSettled {
				if _, err := fmt.Fprintln(conn, approvalRequest); err != nil {
					closed <- err
					return
				}
			}
			result = `{"items":[],"through":29,"nextAfter":29,"done":true,"historySource":"live_owner","execution":"idle"}`
		case name == "updated unrestricted" && request.Method == "session.methods" && request.Params.SessionID == "session-fixture":
			result = `{"methods":[{"name":"session.question.pending","mutating":false},{"name":"session.question.respond","mutating":true}]}`
		case name == "updated unrestricted" && request.Method == "session.question.pending" && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main":
			result = `{"branchId":"main","through":29,"batches":[],"next":null}`
		case name == "updated unrestricted" && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main" &&
			request.Method == mobileNativeModelUpdate && request.Params.ProviderID == "dimcode-api-oauth" && request.Params.ModelID == "m1":
			result = `{"model":{"providerId":"dimcode-api-oauth","modelId":"m1"},"outcome":"adopted"}`
		case name == "updated unrestricted" && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main" &&
			request.Method == mobileNativeContextUsage:
			result = `{"through":29,"contextWindow":10000.0,"estimatedInputTokens":75.0}`
		case name == "updated unrestricted" && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main" &&
			request.Method == mobileNativeModelGet && (request.Params.Through == nil || *request.Params.Through == 29):
			result = `{"branchId":"main","through":29,"configuration":{"model":{"providerId":"dimcode-api-oauth","modelId":"m1"}}}`
		case name == "updated unrestricted" && request.Method == mobileModelQuery && request.Params.SelectableOnly && request.Params.Limit == 128 && request.Params.After == nil:
			result = `{"models":[{"providerId":"dimcode-api-oauth","providerName":"Fixture","model":{"id":"m1","name":"Model 1"}}],"next":null}`
		case name == "updated unrestricted" && !approvalSettled && request.Method == "approval.respond" && request.Params.SessionID == "session-fixture" &&
			request.Params.BranchID == "main" && request.Params.RequestID == "ask-fixture" && request.Params.Decision == "allow":
			approvalSettled = true
			if _, err := fmt.Fprintln(conn, `{"jsonrpc":"2.0","method":"approval.resolved","params":{"sessionId":"session-fixture","branchId":"main","requestId":"ask-fixture","decision":"allow"}}`); err != nil {
				closed <- err
				return
			}
			result = `{}`
		case name == "updated unrestricted" && !forked && request.Method == mobileForkResolve && request.Params.SessionID == "session-fixture" && request.Params.BranchID == "main":
			result = `{"at":29}`
		case name == "updated unrestricted" && !forked && request.Method == "session.fork" && request.Params.SessionID == "session-fixture" && request.Params.At != nil && *request.Params.At == 29:
			forked = true
			result = `{"sessionId":"fork-fixture","sequence":31}`
		case forked && request.Method == "session.catalog" && slices.Equal(request.Params.SessionIDs, []string{"fork-fixture"}):
			result = fmt.Sprintf(`{"sessions":[{"sessionId":"fork-fixture","title":"Fixture copy","cwd":%q,"createdAt":1720000000001,"updatedAt":1720000000001,"closed":false,"running":false,"pendingApprovalCount":0,"pendingQuestionCount":0}]}`, workspace)
		case forked && request.Method == "session.attach" && request.Params.SessionID == "fork-fixture" && request.Params.Mobile && request.Params.ExpectedCwd == workspace:
			result = fmt.Sprintf(`{"sessionId":"fork-fixture","cwd":%q,"defaultBranch":{"branchId":"main","sequence":31}}`, workspace)
		case forked && request.Method == "session.history.mobile" && request.Params.SessionID == "fork-fixture" && request.Params.BranchID == "main":
			result = `{"items":[],"through":31,"nextAfter":31,"done":true,"historySource":"live_owner","execution":"idle"}`
		case forked && request.Method == "session.methods" && request.Params.SessionID == "fork-fixture":
			result = `{"methods":[]}`
		case forked && request.Method == "session.detach" && request.Params.SessionID == "session-fixture":
			result = `{}`
		default:
			closed <- errors.New("unexpected method reached the private App Server")
			return
		}
		if _, err := fmt.Fprintf(conn, `{"jsonrpc":"2.0","id":%d,"result":%s}`+"\n", request.ID, result); err != nil {
			closed <- err
			return
		}
	}
}

func TestMobileReadCapabilitiesRequireTheFullNativeReadContract(t *testing.T) {
	features := []string{"session.history.mobile", "session.catalog", "session.catalog.sessionIds", "session.workspace.summaries", "session.attach.expectedCwd"}
	for i, missing := range features {
		t.Run(missing, func(t *testing.T) {
			partial := append(append([]string{}, features[:i]...), features[i+1:]...)
			ping := mobileBusinessPing(mobileBackendCanRead(partial), false, false, mobileCapabilities{})
			if len(ping.Capabilities) != 1 || ping.Capabilities[0] != "dim.app-server.v4" {
				t.Fatalf("missing %s, but ping enabled reads: %v", missing, ping.Capabilities)
			}
		})
	}
	ping := mobileBusinessPing(mobileBackendCanRead(features), false, false, mobileCapabilities{})
	if strings.Join(ping.Capabilities, ",") != "dim.app-server.v4,workspace_catalog_v1,workspace_catalog_page_v1,workspace_terminal_sessions_v1,session_catalog_page_v1,session_load_summary_v1" {
		t.Fatalf("unexpected capabilities for a ready read-only host: %v", ping.Capabilities)
	}
}
