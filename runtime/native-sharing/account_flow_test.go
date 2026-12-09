package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arcships/rutis-network/link/rcp"
	"golang.org/x/oauth2"
)

func TestControllerInvitationUsesBrowserOnceAndRejectsAccountChanges(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	var issuer, redirect, nonce, challenge string
	var exchanges, refreshes, claims atomic.Int32
	var failRefresh, failKeys, failInfo, badSignature, renamed atomic.Bool
	var subject atomic.Value
	subject.Store("alice")
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	issuer = server.URL
	send := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Error(err)
		}
	}
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		send(w, map[string]any{"issuer": issuer, "authorization_endpoint": issuer + "/authorize", "token_endpoint": issuer + "/token", "userinfo_endpoint": issuer + "/userinfo", "jwks_uri": issuer + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"}})
	})
	enc := base64.RawURLEncoding.EncodeToString
	mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		if failKeys.Load() {
			w.WriteHeader(503)
			return
		}
		send(w, map[string]any{"keys": []any{map[string]string{"alg": "RS256", "kty": "RSA", "kid": "test", "use": "sig", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if r.Form.Get("client_id") != "controller" {
			t.Error("wrong client")
			return
		}
		reply := map[string]any{"access_token": "scoped-access", "refresh_token": "rotated", "token_type": "Bearer", "expires_in": 3600, "scope": "openid profile email fixture.read fixture.connect"}
		if r.Form.Get("grant_type") == "refresh_token" {
			if failRefresh.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			expected := "rotated"
			if refreshes.Load() > 0 {
				expected = "new-rotation"
			}
			if r.Form.Get("refresh_token") != expected {
				t.Error("wrong refresh")
			}
			refreshes.Add(1)
			reply["refresh_token"] = "new-rotation"
		} else {
			if oauth2.S256ChallengeFromVerifier(r.Form.Get("code_verifier")) != challenge || r.Form.Get("redirect_uri") != redirect || r.Form.Get("code") != "fixture-code" {
				t.Error("invalid PKCE exchange")
				return
			}
			exchanges.Add(1)
		}
		now := time.Now()
		body, _ := json.Marshal(map[string]any{"iss": issuer, "sub": subject.Load(), "aud": "controller", "exp": now.Add(time.Minute).Unix(), "iat": now.Unix(), "nonce": nonce})
		unsigned := enc([]byte(`{"alg":"RS256","kid":"test"}`)) + "." + enc(body)
		sum := sha256.Sum256([]byte(unsigned))
		sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
		if err != nil {
			t.Error(err)
			return
		}
		if badSignature.Load() {
			sig[0] ^= 1
		}
		reply["id_token"] = unsigned + "." + enc(sig)
		send(w, reply)
	})
	mux.HandleFunc("/userinfo", func(w http.ResponseWriter, r *http.Request) {
		if failInfo.Load() {
			w.WriteHeader(502)
			return
		}
		if r.Header.Get("Authorization") != "Bearer scoped-access" {
			t.Error("missing scoped token")
		}
		send(w, map[string]string{"sub": subject.Load().(string)})
	})
	mux.HandleFunc("GET /v1/remote/devices", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Query().Get("clientDeviceId"), "dim-") || r.Header.Get("Authorization") != "Bearer scoped-access" {
			t.Error("missing installation or authorization")
		}
		hosts := []accountComputer{{ID: "b", Name: "Desk", HostKey: make([]byte, 32)}, {ID: "a", Name: "Desk", HostKey: make([]byte, 32)}}
		if renamed.Load() {
			hosts = hosts[:1]
			hosts[0].Name = "Desk-1"
		}
		send(w, map[string]any{"devices": hosts})
	})
	mux.HandleFunc("/v1/remote/pair-intents/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer scoped-access" {
			t.Error("unexpected access token")
			return
		}
		var c struct {
			ClientDeviceID   string
			ClientDeviceName string
		}
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			t.Error(err)
			return
		}
		if !strings.HasPrefix(c.ClientDeviceID, "dim-") || c.ClientDeviceName == "" {
			t.Error("missing device identity")
			return
		}
		claims.Add(1)
		send(w, map[string]any{"authorizedClient": accountDevice{ID: "grant", DeviceID: "office", Generation: "g", ClientDeviceID: c.ClientDeviceID}})
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	redirect = fmt.Sprintf("http://127.0.0.1:%d/auth/callback", listener.Addr().(*net.TCPAddr).Port)
	listener.Close()
	setup := controllerSetup{Operation: "claim", Scopes: []string{"fixture.read", "fixture.connect"}, ClientID: "controller", Manager: issuer, Redirect: redirect, Code: "code"}
	account := accountPrincipal{issuer, "alice", "epoch", 1}
	current := func() (accountPrincipal, error) { return account, nil }
	visits := 0
	open := func(address string) error {
		visits++
		u, err := url.Parse(address)
		if err != nil {
			return err
		}
		q := u.Query()
		if q.Get("code_challenge_method") != "S256" || q.Get("scope") != "openid profile email fixture.read fixture.connect" || q.Get("redirect_uri") != redirect {
			t.Fatal("incorrect authorization request")
		}
		nonce, challenge = q.Get("nonce"), q.Get("code_challenge")
		for _, state := range []string{"wrong", q.Get("state")} {
			res, err := http.Get(redirect + "?code=fixture-code&state=" + url.QueryEscape(state))
			if err != nil {
				return err
			}
			res.Body.Close()
			if (res.StatusCode == 200) != (state != "wrong") {
				return fmt.Errorf("callback status %d", res.StatusCode)
			}
		}
		return nil
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	for i := 0; i < 2; i++ {
		setup.Code = strconv.Itoa(i)
		if _, err := controllerOperation(ctx, dir, setup, current, open); err != nil {
			t.Fatal(err)
		}
	}
	if visits != 1 || claims.Load() != 2 || exchanges.Load() != 1 {
		t.Fatal("the saved grant should authorize a second invitation")
	}
	listSetup := setup
	listSetup.Operation, listSetup.Code = "computers", ""
	listed, err := controllerOperation(ctx, dir, listSetup, current, open)
	if err != nil || visits != 1 || len(listed.Computers) != 2 || listed.Computers[0].Label != "Desk-1" || listed.Computers[1].Label != "Desk-2" || listed.Computers[0].Selector == listed.Computers[1].Selector {
		t.Fatalf("list after claim: %v %v", listed.Computers, err)
	}
	renamed.Store(true)
	after, err := controllerOperation(ctx, dir, listSetup, current, open)
	if err != nil || len(after.Computers) != 1 || after.Computers[0].Label != "Desk-1" || after.Computers[0].Selector != listed.Computers[1].Selector {
		t.Fatal("reassigning the displayed label reassigned the shell selector")
	}
	path := filepath.Join(dir, "rcp-controller.json")
	var saved controllerGrant
	if err := load(path, &saved); err != nil {
		t.Fatal(err)
	}
	saved.Token.Expiry = time.Now().Add(-time.Minute)
	if err := writeJSON(path, saved, replaceDurably); err != nil {
		t.Fatal(err)
	}
	failRefresh.Store(true)
	if _, err := controllerOperation(ctx, dir, listSetup, current, open); !temporaryAccountError(err) {
		t.Fatal("a temporary token endpoint outage must keep the controller grant retryable")
	}
	failRefresh.Store(false)
	failKeys.Store(true)
	if _, err := controllerOperation(ctx, dir, setup, current, open); !temporaryAccountError(err) || refreshes.Load() != 1 || claims.Load() != 2 {
		t.Fatal("signing key outage used or lost a pending renewal")
	}
	failKeys.Store(false)
	failInfo.Store(true)
	if _, err := controllerOperation(ctx, dir, setup, current, open); !temporaryAccountError(err) || refreshes.Load() != 1 || claims.Load() != 2 {
		t.Fatal("UserInfo outage used or exchanged the pending renewal")
	}
	failInfo.Store(false)

	if _, err := controllerOperation(ctx, dir, setup, current, open); err != nil {
		t.Fatal(err)
	}
	if visits != 1 || refreshes.Load() != 1 || claims.Load() != 3 {
		t.Fatal("expired access should refresh once")
	}
	if err := load(path, &saved); err != nil {
		t.Fatal(err)
	}
	saved.Token.Expiry = time.Now().Add(-time.Minute)
	if err := writeJSON(path, saved, replaceDurably); err != nil {
		t.Fatal(err)
	}
	badSignature.Store(true)
	if _, err := controllerOperation(ctx, dir, setup, current, open); err == nil || temporaryAccountError(err) || claims.Load() != 3 {
		t.Fatal("an invalid refreshed identity must stop authorization")
	}
	badSignature.Store(false)
	account.Generation++
	subject.Store("other")
	if _, err := controllerOperation(ctx, dir, setup, current, open); err == nil || claims.Load() != 3 {
		t.Fatal("a different browser account claimed an invitation")
	}
	subject.Store("alice")
	changed := func(address string) error { err := open(address); account.Generation++; return err }
	if _, err := controllerOperation(ctx, dir, setup, current, changed); err == nil || claims.Load() != 3 {
		t.Fatal("a login change during consent claimed an invitation")
	}
}

func TestNativeConnectionCredentialsFollowTheDeviceAuthorization(t *testing.T) {
	hostHome, clientHome := t.TempDir(), t.TempDir()
	host, err := deviceExchangeKey(hostHome)
	if err != nil {
		t.Fatal(err)
	}
	client, err := deviceExchangeKey(clientHome)
	if err != nil {
		t.Fatal(err)
	}
	paired := accountDevice{ID: "pair", DeviceID: "host", ClientDeviceID: installationID(client.PublicKey().Bytes()), Generation: "first"}
	baseTicket := accountTicket{AccountID: "fixture", ComputerID: paired.DeviceID, AuthorizedClientID: paired.ID, Generation: paired.Generation, ClientDeviceID: paired.ClientDeviceID, HostKey: host.PublicKey().Bytes(), ClientKey: client.PublicKey().Bytes(), ExpiresAt: time.Now().Add(time.Minute), Relay: "ws://127.0.0.1:12345"}
	var currentGrant atomic.Pointer[accountDevice]
	currentGrant.Store(&paired)
	requests := make(chan accountTicket, 2)
	var attempts atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/remote/devices", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("clientDeviceId") != paired.ClientDeviceID {
			t.Error("wrong installation")
		}
		hosts := []accountComputer{}
		if currentGrant.Load() != nil {
			hosts = append(hosts, accountComputer{ID: paired.DeviceID, Name: "Desk", HostKey: host.PublicKey().Bytes()})
		}
		json.NewEncoder(w).Encode(map[string]any{"devices": hosts})
	})
	mux.HandleFunc("GET /v1/remote/devices/host/authorization", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"authorization": paired})
	})
	mux.HandleFunc("GET /v1/remote/devices/host/authorized-clients", func(w http.ResponseWriter, r *http.Request) {
		list := []accountDevice{}
		if grant := currentGrant.Load(); grant != nil {
			list = append(list, *grant)
		}
		json.NewEncoder(w).Encode(map[string]any{"authorizedClients": list})
	})
	mux.HandleFunc("POST /v1/remote/connections", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ComputerID, ClientDeviceID string
			ClientPublicKey            []byte
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.ComputerID != paired.DeviceID || request.ClientDeviceID != paired.ClientDeviceID || !bytes.Equal(request.ClientPublicKey, client.PublicKey().Bytes()) {
			t.Error("connection requested for a different installation")
			w.WriteHeader(400)
			return
		}
		ticket := baseTicket
		ticket.ID = fmt.Sprintf("attempt-%d", attempts.Add(1))
		requests <- ticket
		json.NewEncoder(w).Encode(map[string]any{"ticket": ticket})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	op := accountOperation{Manager: server.URL, AccessToken: "fixture", Action: "client-credential", ComputerID: paired.DeviceID}
	var first []byte
	var inbound accountOperation
	for range 2 {
		c, err := accountCredential(t.Context(), clientHome, op)
		if err != nil {
			t.Fatal(err)
		}
		dispatched := <-requests
		inbound = op
		inbound.Action, inbound.Ticket = "host-credential", &dispatched
		inbound.Generation, inbound.AuthorizedClientID = paired.Generation, paired.ID
		h, err := accountCredential(t.Context(), hostHome, inbound)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(h.Binding, c.Binding) || bytes.Equal(c.Binding, first) || !bytes.Equal(c.PeerKey, host.PublicKey().Bytes()) || !bytes.Equal(h.PeerKey, client.PublicKey().Bytes()) || h.GrantID != paired.Generation || c.GrantID != paired.Generation || c.Address == h.Address {
			t.Fatal("inconsistent credentials for the two devices")
		}
		first = c.Binding
		op.Generation = paired.Generation
	}
	denied := func(op accountOperation) {
		t.Helper()
		if _, err := accountCredential(t.Context(), hostHome, op); err == nil {
			t.Fatal("invalid host ticket admitted")
		}
	}
	replaced := *inbound.Ticket
	replaced.ClientKey = host.PublicKey().Bytes()
	changed := inbound
	changed.Ticket = &replaced
	denied(changed)
	for _, platform := range []string{"android", "ios", "web"} {
		conflicting := paired
		conflicting.Platform = platform
		currentGrant.Store(&conflicting)
		denied(inbound)
	}
	mobile := paired
	mobile.ClientDeviceID = "mobile-installation"
	mobile.Platform = "android"
	currentGrant.Store(&mobile)
	mobileTicket := *inbound.Ticket
	mobileTicket.ClientDeviceID = mobile.ClientDeviceID
	changed.Ticket = &mobileTicket
	denied(changed)
	currentGrant.Store(&paired)
	denied(changed)
	repaired := paired
	repaired.Generation = "second"
	currentGrant.Store(&repaired)
	denied(inbound)
	currentGrant.Store(&paired)
	expired := *inbound.Ticket
	expired.ExpiresAt = time.Now()
	changed.Ticket = &expired
	denied(changed)
	old := op
	old.Generation = "retired"
	if _, err := accountCredential(t.Context(), clientHome, old); err == nil || attempts.Load() != 2 {
		t.Fatal("a retired authorization requested a new ticket")
	}
	currentGrant.Store(nil)
	denied(inbound)
	if _, err := accountCredential(t.Context(), clientHome, op); err == nil {
		t.Fatal("revoked controller could still obtain a credential")
	}
}

func TestHostSettingsOwnConsentAndDeviceGrantsAcrossSwitches(t *testing.T) {
	dir := t.TempDir()
	if _, err := mutate(dir, "method-on", "lan"); err != nil {
		t.Fatal(err)
	}
	var issuer string
	var grants, requests, refreshes atomic.Int32
	var rejectCached, logoutDuringList, logoutAfterInvite, loggedOut, failHostInfo atomic.Bool
	var invitations atomic.Int32
	var clientsMu sync.Mutex
	var rePairBeforeRevoke, legacyManager atomic.Bool
	var legacyRevokes atomic.Int32
	host, err := deviceExchangeKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	client, err := deviceExchangeKey(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	clientID := installationID(client.PublicKey().Bytes())
	clients := []accountDevice{
		{ID: "a", DeviceID: "fixture", ClientDeviceID: clientID, ClientDeviceName: "Desk", Generation: "one"},
		{ID: "b", DeviceID: "fixture", ClientDeviceID: "second", ClientDeviceName: "Desk", Generation: "two"},
	}
	mux := http.NewServeMux()
	respond := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, map[string]string{"issuer": issuer, "token_endpoint": issuer + "/token", "userinfo_endpoint": issuer + "/userinfo"})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("grant_type") == "refresh_token" {
			n := refreshes.Add(1)
			if r.FormValue("refresh_token") != fmt.Sprintf("renew-%d", n-1) {
				t.Error("did not use the last rotated refresh token")
			}
			respond(w, map[string]any{"access_token": fmt.Sprintf("test-%d", n), "refresh_token": fmt.Sprintf("renew-%d", n), "token_type": "Bearer", "expires_in": 3600})
			return
		}
		if r.FormValue("delegation_code") != "one-time" {
			t.Error("missing consent")
		}
		respond(w, map[string]any{"access_token": "test-0", "refresh_token": "renew-0", "token_type": "Bearer", "expires_in": 3600})
	})
	mux.HandleFunc("GET /userinfo", func(w http.ResponseWriter, _ *http.Request) {
		if failHostInfo.Load() {
			w.WriteHeader(503)
			return
		}
		respond(w, map[string]string{"sub": "account"})
	})
	mux.HandleFunc("POST /v1/remote/devices/register", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, map[string]any{"device": registeredDevice{"fixture"}})
	})
	mux.HandleFunc("GET /v1/remote/devices/fixture/authorized-clients", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if rejectCached.Swap(false) || r.Header.Get("Authorization") != fmt.Sprintf("Bearer test-%d", refreshes.Load()) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if logoutDuringList.Load() {
			loggedOut.Store(true)
		}
		clientsMu.Lock()
		defer clientsMu.Unlock()
		respond(w, map[string]any{"authorizedClients": clients})
	})
	mux.HandleFunc("POST /v1/remote/devices/fixture/pair-intents", func(w http.ResponseWriter, _ *http.Request) {
		invitations.Add(1)
		if logoutAfterInvite.Load() {
			loggedOut.Store(true)
		}
		respond(w, map[string]any{"pairIntent": accountInvitation{DeviceID: "fixture", PairCode: "test-code", QRPayload: "test-qr", ExpiresAt: time.Now().Add(time.Minute)}})
	})
	mux.HandleFunc("DELETE /v1/remote/devices/fixture/authorized-clients/b", func(w http.ResponseWriter, _ *http.Request) {
		legacyRevokes.Add(1)
		respond(w, map[string]bool{"ok": true})
	})
	mux.HandleFunc("DELETE /v1/remote/devices/fixture/authorization", func(w http.ResponseWriter, r *http.Request) {
		if legacyManager.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var req struct{ ClientDeviceID, ExpectedGeneration, OperationID string }
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.ClientDeviceID != "second" || req.OperationID == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		clientsMu.Lock()
		defer clientsMu.Unlock()
		if rePairBeforeRevoke.Swap(false) {
			clients[1].Generation = "replacement"
		}
		if clients[1].Generation != req.ExpectedGeneration {
			w.WriteHeader(http.StatusConflict)
			return
		}
		clients = clients[:1]
		respond(w, map[string]any{"ok": true, "operationId": req.OperationID})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	issuer = srv.URL
	login := hostLogin{Available: true, Owner: "login-a", Display: "Local account", Subject: "account", Issuer: issuer, Manager: issuer, Host: &hostClient{ClientID: "host", Scopes: []string{"openid"}}}
	owner := func(_ context.Context, _ string, r delegationRequest) (hostLogin, error) {
		if loggedOut.Load() {
			return hostLogin{Available: true}, nil
		}
		out := login
		if r.Challenge != "" {
			if r.Owner != out.Owner || r.DeviceName == "" {
				t.Fatal("consent belongs to another login or computer")
			}
			out.DelegationCode = "one-time"
			grants.Add(1)
		}
		return out, nil
	}
	action := func(args ...string) hostView {
		t.Helper()
		v, err := hostSession(t.Context(), dir, args, nil, nil, owner)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	initial := action("status")
	if initial.Enabled || initial.Authorized || initial.Owner != login.Owner {
		t.Fatal("unexpected initial account")
	}
	if v := action("enable", login.Owner); v.Enabled || !v.Changed || grants.Load() != 0 {
		t.Fatal("activation bypassed consent")
	}
	if v := action("authorize", login.Owner); !v.Enabled || !v.Authorized {
		t.Fatal("consent failed")
	}
	if v := action("invite", login.Owner); v.Invitation == nil || len(v.Devices) != 2 || v.Devices[1].Label != "Desk-2" {
		t.Fatal("invitation or duplicate device labels missing")
	}
	logoutDuringList.Store(true)
	for _, args := range [][]string{{"invite", login.Owner}, {"revoke", login.Owner, "b", "two"}} {
		loggedOut.Store(false)
		v, err := hostSession(t.Context(), dir, args, nil, nil, owner)
		if err == nil || v.Invitation != nil || len(v.Devices) != 0 || invitations.Load() != 1 || legacyRevokes.Load() != 0 {
			t.Fatal("a device management operation crossed a login change")
		}
	}
	logoutDuringList.Store(false)
	loggedOut.Store(false)
	logoutAfterInvite.Store(true)
	if v, err := hostSession(t.Context(), dir, []string{"invite", login.Owner}, nil, nil, owner); err == nil || v.Invitation != nil || invitations.Load() != 2 {
		t.Fatal("an invitation result escaped its initiating login")
	}
	logoutAfterInvite.Store(false)
	loggedOut.Store(false)
	if v := action("disable", login.Owner); v.Enabled || !v.Authorized || len(action("devices", login.Owner).Devices) != 2 {
		t.Fatal("disabling access lost grants")
	}
	if !action("invite", login.Owner).Changed {
		t.Fatal("created an invitation while off")
	}
	before := requests.Load()
	var out bytes.Buffer
	_, err = hostSession(t.Context(), dir, []string{"host-credential"}, &accountOperation{ComputerID: "fixture", Ticket: &accountTicket{}}, func(grant rcp.Credentials) error { return json.NewEncoder(&out).Encode(grant) }, owner)
	if err == nil || out.Len() != 0 || requests.Load() != before {
		t.Fatal("issued or requested a credential while paused")
	}
	if _, err = hostSession(t.Context(), dir, []string{"revoke", login.Owner, "b", "old-generation"}, nil, nil, owner); err == nil {
		t.Fatal("revoked a replacement authorization")
	}
	legacyManager.Store(true)
	if _, err = hostSession(t.Context(), dir, []string{"revoke", login.Owner, "b", "two"}, nil, nil, owner); err == nil || legacyRevokes.Load() != 0 {
		t.Fatal("used an unfenced revoke when the Manager rejected the fenced route")
	}
	legacyManager.Store(false)
	rePairBeforeRevoke.Store(true)
	if _, err = hostSession(t.Context(), dir, []string{"revoke", login.Owner, "b", "two"}, nil, nil, owner); err == nil || err.Error() != "this device authorization changed" {
		t.Fatalf("did not detect a re-pair between list and revoke: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, revokedNotice(login.Owner, "fixture", "b", "two"))); !os.IsNotExist(err) {
		t.Fatalf("reported a stale revoke as confirmed: %v", err)
	}
	if current := action("devices", login.Owner).Devices; len(current) != 2 || current[1].ID != "b" || current[1].Generation != "replacement" {
		t.Fatalf("the replacement grant did not survive: %+v", current)
	}
	if v := action("revoke", login.Owner, "b", "replacement"); len(v.Devices) != 1 || v.Devices[0].ID != "a" {
		t.Fatal("revoke affected the other device")
	}
	if !action("enable", login.Owner).Enabled || grants.Load() != 1 {
		t.Fatal("resuming required a second delegation")
	}
	native, err := readSettings(dir)
	if err != nil || !native.methodEnabled("lan") || native.methodEnabled("tailscale") {
		t.Fatal("account settings changed local methods")
	}
	ticket := accountTicket{ID: "attempt", AccountID: "fixture", ComputerID: "fixture", AuthorizedClientID: "a", Generation: "one", ClientDeviceID: clientID, HostKey: host.PublicKey().Bytes(), ClientKey: client.PublicKey().Bytes(), Relay: "ws://127.0.0.1:12345", ExpiresAt: time.Now().Add(time.Minute)}
	op := accountOperation{ComputerID: ticket.ComputerID, AuthorizedClientID: ticket.AuthorizedClientID, Generation: ticket.Generation, Ticket: &ticket}
	issue := func(allowed bool) {
		t.Helper()
		var pipe bytes.Buffer
		_, err := hostSession(t.Context(), dir, []string{"host-credential"}, &op, func(grant rcp.Credentials) error { return json.NewEncoder(&pipe).Encode(grant) }, owner)
		if !allowed {
			if err == nil || pipe.Len() != 0 {
				t.Fatal("released a credential after logout")
			}
			return
		}
		var grant rcp.Credentials
		if err != nil || json.NewDecoder(&pipe).Decode(&grant) != nil || grant.GrantID != ticket.Generation || !bytes.Equal(grant.PeerKey, ticket.ClientKey) || !bytes.Equal(grant.PrivateKey, host.Bytes()) {
			t.Fatal("did not recover the authorized device credential")
		}
	}
	file := filepath.Join(dir, "rcp-host.json")
	var saved sharingHost
	if err := load(file, &saved); err != nil {
		t.Fatal(err)
	}
	saved.Token.Expiry = time.Now().Add(-time.Minute)
	if err := writeJSON(file, saved, replaceDurably); err != nil {
		t.Fatal(err)
	}
	failHostInfo.Store(true)
	var admitted bool
	_, err = hostSession(t.Context(), dir, []string{"host-credential"}, &op, func(rcp.Credentials) error { admitted = true; return nil }, owner)
	if !temporaryAccountError(err) || admitted || refreshes.Load() != 1 {
		t.Fatal("unverified host token reached terminal admission")
	}
	failHostInfo.Store(false)
	issue(true)
	rejectCached.Store(true)
	issue(true)
	issue(true)
	if grants.Load() != 1 || refreshes.Load() != 2 {
		t.Fatal("host access did not survive expiry and a manager rejection with one delegation")
	}
	clientsMu.Lock()
	clients = append(clients,
		accountDevice{ID: "ios", DeviceID: "fixture", ClientDeviceID: "ios-installation", ClientDeviceName: "iOS", Generation: "ios-g1", Platform: "ios"},
		accountDevice{ID: "android", DeviceID: "fixture", ClientDeviceID: "android-installation", ClientDeviceName: "Android", Generation: "android-g1", Platform: "android"},
	)
	clientsMu.Unlock()
	if _, err := hostSession(t.Context(), dir, []string{"mobile-enable", login.Owner, iosNanoPolicy}, nil, nil, owner); !errors.Is(err, errIOSMobilePolicy) {
		t.Fatalf("enabled a restricted policy without the OAuth owner: %v", err)
	}
	login.IOSEligibilityAvailable = true
	action("mobile-enable", login.Owner, iosNanoPolicy)
	restricted := ticket
	restricted.AccountID, restricted.AuthorizedClientID, restricted.ClientDeviceID, restricted.Generation = login.Subject, "ios", "ios-installation", "ios-g1"
	restricted.ClientPolicy = &accountIOSPolicy{Name: iosNanoPolicy, Issuer: issuer, Subject: login.Subject}
	route := func(ticket accountTicket) (accountReceiver, error) {
		return currentHostReceiver(t.Context(), dir, login.Owner, ticket, owner, false)
	}
	if receiver, err := route(restricted); err != nil || receiver != accountReceiverMobile {
		t.Fatalf("Nano did not reach the mobile receiver: %v", err)
	}
	store := restricted
	store.ClientPolicy = &accountIOSPolicy{Name: iosStorePolicy, Issuer: issuer, Subject: login.Subject}
	if _, err := route(store); !errors.Is(err, errIOSMobilePolicy) {
		t.Fatalf("Nano activation also admitted Store: %v", err)
	}
	action("mobile-enable", login.Owner, iosStorePolicy)
	if receiver, err := route(store); err != nil || receiver != accountReceiverMobile {
		t.Fatalf("Store did not reach the mobile receiver: %v", err)
	}
	android := store
	android.AuthorizedClientID, android.ClientDeviceID, android.Generation = "android", "android-installation", "android-g1"
	if _, err := route(android); !errors.Is(err, errIOSMobilePolicy) {
		t.Fatalf("an iOS policy reached Android: %v", err)
	}
	wrongIssuer := store
	wrongIssuer.ClientPolicy = &accountIOSPolicy{Name: iosStorePolicy, Issuer: "https://other.example.test", Subject: login.Subject}
	if _, err := route(wrongIssuer); !errors.Is(err, errIOSMobilePolicy) {
		t.Fatalf("admitted a policy issued for another account service: %v", err)
	}
	action("mobile-enable", login.Owner)
	if _, err := route(store); !errors.Is(err, errIOSMobilePolicy) {
		t.Fatalf("enabled Store without explicitly selecting that channel: %v", err)
	}
	android.ClientPolicy = nil
	if receiver, err := route(android); err != nil || receiver != accountReceiverMobile {
		t.Fatalf("iOS policy selection affected an unrestricted Android: %v", err)
	}
	android.ExpiresAt = time.Now().Add(-time.Minute)
	if _, err := route(android); err == nil {
		t.Fatal("an expired ticket opened a new mobile receiver")
	}
	if receiver, err := currentHostReceiver(t.Context(), dir, login.Owner, android, owner, true); err != nil || receiver != accountReceiverMobile {
		t.Fatalf("a live mobile connection could not verify its current grant after ticket expiry: %v", err)
	}
	android.Generation = "old-generation"
	if _, err := currentHostReceiver(t.Context(), dir, login.Owner, android, owner, true); err == nil {
		t.Fatal("a live mobile connection kept authority after its grant changed")
	}
	logoutDuringList.Store(true)
	issue(false)
	issue(false)
	loggedOut.Store(false)
	previous := login.Owner
	login.Owner = "login-b"
	if v := action("invite", previous); v.Enabled || !v.Changed || v.Invitation != nil {
		t.Fatal("stale selection reused another account")
	}
}
