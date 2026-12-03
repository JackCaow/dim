//go:build rcpintegration && !windows

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/oauth2"
)

const fixtureManagerAccount = "manager-fixture"

type accountFixture struct {
	root    string
	mu      sync.Mutex
	control *websocket.Conn
	results map[string]chan bool
	clients map[string]accountDevice
	host    accountComputer
	relay   string
}

func (f *accountFixture) manager() http.Handler {
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("PUT /v1/remote/endpoints/{endpoint}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("endpoint") != "native-host" {
			http.Error(w, "only one computer endpoint may be registered", http.StatusBadRequest)
			return
		}
		reply(w, map[string]any{"endpoint": map[string]string{"id": r.PathValue("endpoint"), "accountId": fixtureManagerAccount}})
	})
	mux.HandleFunc("GET /v1/remote/daemon/control", func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		var hello struct {
			Type, DeviceID          string
			Endpoints               []string
			SupportedClientPolicies []string
		}
		if ws.ReadJSON(&hello) != nil || hello.Type != "daemon.hello" || hello.DeviceID != f.host.ID || !slices.Equal(hello.Endpoints, []string{"native-host"}) || len(hello.SupportedClientPolicies) != 0 {
			return
		}
		f.mu.Lock()
		f.control = ws
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			if f.control == ws {
				f.control = nil
			}
			f.mu.Unlock()
		}()
		for {
			var msg struct{ Type, TicketID, Result string }
			if ws.ReadJSON(&msg) != nil {
				return
			}
			if msg.Type == "connection.result" {
				f.mu.Lock()
				if ch := f.results[msg.TicketID]; ch != nil {
					select {
					case ch <- msg.Result == "ready":
					default:
					}
				}
				f.mu.Unlock()
			}
		}
	})
	mux.HandleFunc("GET /v1/remote/devices", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		hosts := []accountComputer{}
		if _, ok := f.clients[r.URL.Query().Get("clientDeviceId")]; ok {
			hosts = append(hosts, f.host)
		}
		reply(w, map[string]any{"devices": hosts})
	})
	mux.HandleFunc("GET /v1/remote/devices/{id}/authorized-clients", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		clients := []accountDevice{}
		for _, c := range f.clients {
			clients = append(clients, c)
		}
		reply(w, map[string]any{"authorizedClients": clients})
	})
	mux.HandleFunc("GET /v1/remote/devices/{id}/authorization", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		reply(w, map[string]any{"authorization": f.clients[r.URL.Query().Get("clientDeviceId")]})
	})
	mux.HandleFunc("POST /fixture/re-pair/{installation}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		installation := r.PathValue("installation")
		client, ok := f.clients[installation]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		client.Generation = rand.Text()
		f.clients[installation] = client
		reply(w, client)
	})
	mux.HandleFunc("DELETE /v1/remote/devices/{id}/authorization", func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ClientDeviceID, ExpectedGeneration, OperationID string }
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.OperationID == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if c, ok := f.clients[req.ClientDeviceID]; ok {
			if c.Generation != req.ExpectedGeneration {
				w.WriteHeader(http.StatusConflict)
				return
			}
			delete(f.clients, req.ClientDeviceID)
			if c.ID == "first" {
				if err := os.WriteFile(filepath.Join(f.root, "manager-outage"), nil, 0600); err != nil {
					panic(err)
				}
			}
		}
		reply(w, map[string]any{"ok": true, "operationId": req.OperationID})
	})
	mux.HandleFunc("POST /v1/remote/connections", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ComputerID, ClientDeviceID, RequestedClientPolicy string
			ClientPublicKey                                   []byte
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(400)
			return
		}
		f.mu.Lock()
		c, ok := f.clients[req.ClientDeviceID]
		if !ok || req.ComputerID != f.host.ID {
			f.mu.Unlock()
			w.WriteHeader(403)
			return
		}
		ticket := accountTicket{ID: rand.Text(), ComputerID: f.host.ID, AccountID: fixtureManagerAccount, AuthorizedClientID: c.ID, Generation: c.Generation, ClientDeviceID: c.ClientDeviceID, HostKey: f.host.HostKey, ClientKey: req.ClientPublicKey, ExpiresAt: time.Now().Add(8 * time.Second), Relay: f.relay}
		if req.RequestedClientPolicy != "" {
			ticket.ClientPolicy, _ = json.Marshal(map[string]string{"name": req.RequestedClientPolicy, "issuer": "https://example.test", "subject": fixtureManagerAccount})
		}
		if _, err := os.Stat(filepath.Join(f.root, "other-ticket-account")); err == nil {
			ticket.AccountID = "other"
		}
		done := make(chan bool, 1)
		f.results[ticket.ID] = done
		var sent bool
		if f.control != nil {
			sent = f.control.WriteJSON(accountControlEvent{"connection.requested", ticket, true}) == nil
		}
		f.mu.Unlock()
		defer func() { f.mu.Lock(); delete(f.results, ticket.ID); f.mu.Unlock() }()
		if sent {
			select {
			case ready := <-done:
				if ready {
					reply(w, map[string]any{"ticket": ticket})
					return
				}
			case <-r.Context().Done():
				return
			case <-time.After(6 * time.Second):
			}
		}
		w.WriteHeader(http.StatusConflict)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/remote/devices") {
			if _, err := os.Stat(filepath.Join(f.root, "manager-outage")); err == nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func pairedRelay(root string) *httptest.Server {
	var mu sync.Mutex
	slots := make(map[string]chan *websocket.Conn)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		ticket := r.URL.Query().Get("ticket")
		match, second := slots[ticket]
		if second {
			delete(slots, ticket)
		} else {
			match = make(chan *websocket.Conn, 1)
			slots[ticket] = match
		}
		mu.Unlock()
		if second {
			match <- c
			return
		}
		defer c.Close()
		var peer *websocket.Conn
		select {
		case peer = <-match:
		case <-time.After(10 * time.Second):
			return
		}
		defer peer.Close()
		if os.Rename(filepath.Join(root, "pause-next"), filepath.Join(root, "pair-paused")) == nil {
			end := time.Now().Add(8 * time.Second)
			for {
				if _, err := os.Stat(filepath.Join(root, "resume-pair")); err == nil {
					break
				}
				if time.Now().After(end) {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		forward := func(from, to *websocket.Conn) {
			for {
				kind, b, err := from.ReadMessage()
				if err != nil || to.WriteMessage(kind, b) != nil {
					break
				}
			}
			to.Close()
		}
		done := make(chan struct{})
		go func() { defer close(done); forward(c, peer) }()
		forward(peer, c)
		<-done
	}))
}

func TestAccountDeviceLifecycle(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dim-rcp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	die := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	bin := filepath.Join(root, "bin")
	die(os.Mkdir(bin, 0700))
	cli := os.Getenv("DIM_SHARING_TEST_CLI")
	if cli == "" {
		cli = filepath.Join("..", "..", "target", "debug", "dimcode")
	}
	cli, err = filepath.Abs(cli)
	die(err)
	for dst, src := range map[string]string{"dim-ui": cli, "dim-terminal-transport": filepath.Join(filepath.Dir(cli), "dim-terminal-transport"), "dim-sharing": filepath.Join(filepath.Dir(cli), "dim-sharing")} {
		target := filepath.Join(bin, dst)
		if os.Link(src, target) != nil {
			in, err := os.Open(src)
			die(err)
			out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
			die(err)
			_, err = io.Copy(out, in)
			die(err)
			die(out.Close())
			die(in.Close())
		}
	}
	die(os.WriteFile(filepath.Join(bin, "dimcode"), []byte("#!/bin/sh\nif [ \"$1\" = sharing-account-owner ]; then cat \"$2/fixture-login.json\"; else exec \"$(dirname \"$0\")/dim-ui\" \"$@\"; fi\n"), 0700))
	relay := pairedRelay(root)
	defer relay.Close()
	f := accountFixture{root: root, clients: map[string]accountDevice{}, results: map[string]chan bool{}, relay: relay.URL}
	manager := httptest.NewUnstartedServer(f.manager())
	defer manager.Close()
	managerURL := "http://" + manager.Listener.Addr().String()
	login := hostLogin{Owner: "fixture/1", Display: "Fixture", Available: true, Issuer: managerURL, Manager: managerURL, Subject: "fixture", Host: &hostClient{"fixture", []string{"openid"}}}
	token := oauth2.Token{AccessToken: "local-test", TokenType: "Bearer", RefreshToken: "local-test", Expiry: time.Now().Add(time.Hour)}
	for _, name := range []string{"host", "first", "second", "third"} {
		h := filepath.Join(root, name)
		dir := filepath.Join(h, "rust", "sharing")
		die(os.MkdirAll(dir, 0700))
		die(save(filepath.Join(h, "fixture-login.json"), login))
		_, err := mutate(dir, "rename", name)
		die(err)
		key, err := deviceExchangeKey(dir)
		die(err)
		if name == "host" {
			f.host = accountComputer{ID: "host", Name: name, HostKey: key.PublicKey().Bytes()}
			die(save(filepath.Join(dir, "rcp-host.json"), sharingHost{Version: 1, Owner: login.Owner, Issuer: login.Issuer, Subject: login.Subject, Manager: managerURL, ClientID: login.Host.ClientID, ComputerID: name, Enabled: true, Scopes: login.Host.Scopes, Token: token}))
		} else {
			id := installationID(key.PublicKey().Bytes())
			f.clients[id] = accountDevice{ID: name, DeviceID: "host", ClientDeviceID: id, ClientDeviceName: name, Generation: rand.Text()}
			die(save(filepath.Join(dir, "rcp-controller.json"), controllerGrant{Scopes: []string{"read"}, Version: 1, Account: accountPrincipal{login.Issuer, login.Subject, "fixture", 1}, ClientID: "fixture", Manager: managerURL, Token: token}))
		}
	}
	for id, platform := range map[string]string{"android": "android", "ios": "ios", "no-platform": "", "unsupported": "web"} {
		f.clients["installation-"+id] = accountDevice{ID: id, DeviceID: "host", ClientDeviceID: "installation-" + id, ClientDeviceName: id, Generation: rand.Text(), Platform: platform}
	}
	manager.Start()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "--test", "--test-name-pattern=account device lifecycle", "scripts/native-sharing-flow.mjs")
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "DIM_TEST_RCP_HOMES="+root, "DIM_SHARING_TEST_CLI="+filepath.Join(bin, "dim-ui"), "DIM_TEST_RCP_MANAGER="+manager.URL)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	die(cmd.Run())
}
