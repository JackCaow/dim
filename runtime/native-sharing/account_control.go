package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const maxAccountPeers = 8

type accountControlEvent struct {
	Type           string        `json:"type"`
	Ticket         accountTicket `json:"ticket"`
	AwaitHostReady bool          `json:"awaitHostReady"`
}

const (
	accountPoll         = 2 * time.Second
	accountCheckTimeout = 3 * time.Second
	accountGrace        = 16 * time.Second
)

type accountPeers struct {
	mu      sync.Mutex
	active  map[string]accountPeer
	pending map[string]accountPeer
}

type accountPeerSnapshot struct {
	active, pending map[string]accountPeer
}

func (p *accountPeers) snapshot() accountPeerSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return accountPeerSnapshot{maps.Clone(p.active), maps.Clone(p.pending)}
}

func (p *accountPeers) replaceNative(id string, next accountPeer) {
	p.mu.Lock()
	old, pending := p.active[id], p.pending[id]
	p.active[id] = next
	delete(p.pending, id)
	p.mu.Unlock()
	old.close()
	pending.close()
}

func (p *accountPeers) stage(id string, next accountPeer) bool {
	p.mu.Lock()
	old := p.pending[id]
	if old.confirming {
		p.mu.Unlock()
		return false
	}
	p.pending[id] = next
	p.mu.Unlock()
	old.close()
	return true
}

func (p *accountPeers) promote(id string, next accountPeer, firstPing func() error) error {
	p.mu.Lock()
	pending := p.pending[id]
	if pending.link == nil || pending.link != next.link || pending.confirming {
		p.mu.Unlock()
		return errors.New("mobile ticket was replaced before becoming active")
	}
	// A successor cannot displace this ticket while its success is on the wire.
	// The short write deadline limits the reservation without holding the shared mutex.
	pending.confirming = true
	p.pending[id] = pending
	p.mu.Unlock()
	err := firstPing()
	p.mu.Lock()
	if p.pending[id].link != next.link {
		p.mu.Unlock()
		return errors.New("mobile ticket was retired before becoming active")
	}
	delete(p.pending, id)
	if err != nil {
		p.mu.Unlock()
		return err
	}
	old := p.active[id]
	p.active[id] = next
	p.mu.Unlock()
	old.close()
	return nil
}

func (p *accountPeers) retire(match func(string, accountPeer) bool) {
	p.mu.Lock()
	var retired []accountPeer
	for _, rows := range [2]map[string]accountPeer{p.active, p.pending} {
		for id, peer := range rows {
			if match(id, peer) {
				delete(rows, id)
				peer.link.stop()
				retired = append(retired, peer)
			}
		}
	}
	p.mu.Unlock()
	for _, peer := range retired {
		peer.close()
	}
}

func (p *accountPeers) retireUnavailable(ctx context.Context, snapshot accountPeerSnapshot, current hostView, saved sharingHost, temporary bool) {
	now := time.Now()
	p.retire(func(id string, peer accountPeer) bool {
		// A pending receiver may have become active during the grant read. A different
		// receiver started after that snapshot needs its own authorization check.
		if snapshot.active[id].link != peer.link && snapshot.pending[id].link != peer.link {
			return false
		}
		allowed := temporary || current.control != nil && peer.owner == current.Owner && peer.computer == current.control.ComputerID && slices.ContainsFunc(current.grants, func(d accountDevice) bool {
			return d.ID == id && d.Generation == peer.generation && d.ClientDeviceID == peer.clientID
		})
		expired := !peer.confirming && !now.Before(peer.expires) && !peer.attached()
		if peer.mobile != nil {
			if !saved.MobileEnabled {
				return true
			}
			if policy := peer.mobile.ticket.ClientPolicy; policy != nil &&
				(!slices.Contains(saved.MobileIOSPolicies, policy.Name) || !temporary && !current.iosEligibilityAvailable) {
				return true
			}
		}
		return !allowed || peer.link.active(ctx) != nil || expired
	})
}

const revokedPrefix = "rcp-revoked-"

func revokedNotice(owner, computer, grant, generation string) string {
	hash := sha256.Sum256([]byte(owner + "\x00" + computer + "\x00" + grant + "\x00" + generation))
	return revokedPrefix + hex.EncodeToString(hash[:])
}

func (p *accountPeers) retireConfirmed(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), revokedPrefix) {
			continue
		}
		p.retire(func(id string, peer accountPeer) bool {
			return entry.Name() == revokedNotice(peer.owner, peer.computer, id, peer.generation)
		})
		os.Remove(filepath.Join(dir, entry.Name()))
	}
}

func serveAccountSharing(ctx context.Context, dir, runtimeDir, endpoint string, changed <-chan struct{}) {
	go (mobileAttachmentStore{dir: dir}).reclaimWhileServing(ctx)
	peers := &accountPeers{active: make(map[string]accountPeer), pending: make(map[string]accountPeer)}
	var done chan struct{}
	var stop context.CancelFunc
	var connected *sharingHost
	var mobileReady, connectedMobile bool
	var mobilePolicyReady bool
	var connectedPolicies []string
	var mobileProbeAt time.Time
	defer func() {
		if done != nil {
			stop()
			<-done
		}
		peers.retire(func(string, accountPeer) bool { return true })
	}()
	tick := time.NewTicker(accountPoll)
	defer tick.Stop()
	lastOK := time.Now()
	var retryAt, started time.Time
	backoff := time.Second
	for ctx.Err() == nil {
		peers.retireConfirmed(dir)
		currentPeers := peers.snapshot()
		var v hostView
		var saved sharingHost
		err := load(filepath.Join(dir, "rcp-host.json"), &saved)
		if err == nil && saved.Enabled {
			check, cancel := context.WithTimeout(ctx, accountCheckTimeout)
			v, err = hostSession(check, dir, []string{"control"}, nil, nil, readHostLogin)
			cancel()
		}
		now := time.Now()
		temporary := temporaryAccountError(err) && now.Sub(lastOK) < accountGrace
		if err == nil {
			lastOK = now
		}
		if !saved.Enabled || !saved.MobileEnabled {
			mobileReady, mobilePolicyReady, mobileProbeAt = false, false, time.Time{}
		} else if v.control != nil && !now.Before(mobileProbeAt) {
			mobileReady, mobilePolicyReady = probeMobileBackend(ctx, endpoint)
			mobileProbeAt = now.Add(10 * time.Second)
		}
		var policies []string
		if mobilePolicyReady && v.control != nil && v.iosEligibilityAvailable {
			policies = v.control.MobileIOSPolicies
		}
		peers.retireUnavailable(ctx, currentPeers, v, saved, temporary)
		if done != nil && (mobileReady != connectedMobile || !temporary && (v.control == nil || v.Owner != connected.Owner || v.control.ComputerID != connected.ComputerID || v.control.Token.AccessToken != connected.Token.AccessToken || !slices.Equal(policies, connectedPolicies))) {
			stop()
		}
		if done == nil && v.control != nil && !now.Before(retryAt) {
			control, cancel := context.WithCancel(ctx)
			stop = cancel
			connected = v.control
			connectedMobile = mobileReady
			connectedPolicies = policies
			started = now
			done = make(chan struct{})
			go func(finished chan struct{}, allowMobile bool, policies []string) {
				defer close(finished)
				defer cancel()
				_ = accountPresence(control, ctx, dir, runtimeDir, endpoint, v, peers, allowMobile, policies)
			}(done, mobileReady, policies)
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-tick.C:
		case <-done:
			stop()
			done = nil
			if time.Since(started) >= 30*time.Second {
				backoff = time.Second
			}
			if v.control != nil && connected.Token.AccessToken == v.control.Token.AccessToken && connectedMobile == mobileReady && slices.Equal(policies, connectedPolicies) {
				retryAt = time.Now().Add(backoff)
				backoff = min(2*backoff, 30*time.Second)
			} else {
				retryAt = time.Time{}
				backoff = time.Second
			}
		}
	}
}

func accountPresence(parent, lifetime context.Context, dir, runtimeDir, endpoint string, v hostView, peers *accountPeers, allowMobile bool, policies []string) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	state := v.control
	op := accountOperation{Action: "presence", Manager: state.Manager, ComputerID: state.ComputerID, AccessToken: state.Token.AccessToken}
	id := "native-" + state.ComputerID
	reg := struct {
		DeviceID     string   `json:"deviceId"`
		Label        string   `json:"label"`
		Scope        string   `json:"scope"`
		RootHash     string   `json:"rootHash"`
		RootLabel    string   `json:"rootLabel"`
		Capabilities []string `json:"capabilities"`
	}{state.ComputerID, "Dim", "computer", id, "Dim", []string{"dim.app-server.v4"}}
	if allowMobile {
		reg.Capabilities = append(reg.Capabilities, "rcp.v2")
	}
	type endpointRegistration struct {
		Endpoint struct {
			ID        string `json:"id"`
			AccountID string `json:"accountId"`
		} `json:"endpoint"`
	}
	var registered endpointRegistration
	if err := op.call(ctx, http.MethodPut, []string{"endpoints", id}, nil, reg, &registered); err != nil {
		return err
	}
	if registered.Endpoint.ID != id || registered.Endpoint.AccountID == "" {
		return errors.New("manager did not confirm the account endpoint")
	}
	base, err := url.Parse(state.Manager)
	if err != nil {
		return err
	}
	address := base.JoinPath("v1", "remote", "daemon", "control")
	if address.Scheme == "https" {
		address.Scheme = "wss"
	} else {
		address.Scheme = "ws"
	}
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	ws, res, err := dialer.DialContext(ctx, address.String(), http.Header{"Authorization": {"Bearer " + state.Token.AccessToken}})
	if err != nil {
		if res != nil {
			res.Body.Close()
		}
		return errors.New("account presence unavailable")
	}
	defer ws.Close()
	stop := context.AfterFunc(ctx, func() { ws.Close() })
	defer stop()
	write := func(msg any) error { ws.SetWriteDeadline(time.Now().Add(3 * time.Second)); return ws.WriteJSON(msg) }
	hello := struct {
		Type                    string   `json:"type"`
		DeviceID                string   `json:"deviceId"`
		Endpoints               []string `json:"endpoints"`
		Capabilities            []string `json:"capabilities"`
		SupportedClientPolicies []string `json:"supportedClientPolicies,omitempty"`
	}{"daemon.hello", state.ComputerID, []string{id}, []string{"control.heartbeat", "connection.result.v1"}, policies}
	if err = write(hello); err != nil {
		return err
	}
	ws.SetReadLimit(64 << 10)
	ws.SetReadDeadline(time.Now().Add(35 * time.Second))
	ws.SetPongHandler(func(string) error { return ws.SetReadDeadline(time.Now().Add(35 * time.Second)) })
	events := make(chan accountControlEvent)
	go func() {
		defer close(events)
		for {
			var e accountControlEvent
			if ws.ReadJSON(&e) != nil {
				return
			}
			select {
			case events <- e:
			case <-ctx.Done():
				return
			}
		}
	}()
	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-heartbeat.C:
			if err := ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(3*time.Second)); err != nil {
				return err
			}
			if err := write(struct {
				Type string `json:"type"`
			}{"control.heartbeat"}); err != nil {
				return err
			}
			continue
		case e, ok := <-events:
			if !ok {
				return errors.New("account control closed")
			}
			if e.Type != "connection.requested" {
				continue
			}
			t := e.Ticket
			currentPeers := peers.snapshot()
			current, replacing := currentPeers.active[t.AuthorizedClientID]
			staged, waiting := currentPeers.pending[t.AuthorizedClientID]
			code := ""
			if t.ComputerID != state.ComputerID || t.AccountID != registered.Endpoint.AccountID || !validSegment(t.ID) || !time.Now().Before(t.ExpiresAt) ||
				t.ClientPolicy != nil && !slices.Contains(policies, t.ClientPolicy.Name) {
				code = "host_not_ready"
			} else if current.ticket == t.ID || staged.ticket == t.ID {
				continue
			} else if !replacing && !waiting && len(currentPeers.active)+len(currentPeers.pending) >= maxAccountPeers {
				code = "host_not_ready"
			} else if err := prepareHostTicket(lifetime, ctx, dir, runtimeDir, endpoint, wd, v.Owner, t, allowMobile, readHostLogin, peers); err != nil {
				code = "host_not_ready"
			}
			if e.AwaitHostReady {
				result := "ready"
				if code != "" {
					result = "failed"
				}
				msg := struct {
					Type     string `json:"type"`
					TicketID string `json:"ticketId"`
					Result   string `json:"result"`
					Code     string `json:"code,omitempty"`
				}{"connection.result", t.ID, result, code}
				if err := write(msg); err != nil {
					return err
				}
			}
		}
	}
}

func currentHostReceiver(ctx context.Context, dir, owner string, t accountTicket, login accountOwner, admitted bool) (accountReceiver, error) {
	op := accountOperation{ComputerID: t.ComputerID, AuthorizedClientID: t.AuthorizedClientID, Generation: t.Generation, Ticket: &t, Admitted: admitted}
	v, err := hostSession(ctx, dir, []string{"host-receiver", owner}, &op, nil, login)
	return v.receiver, err
}

func prepareHostTicket(lifetime, startup context.Context, dir, runtimeDir, endpoint, wd, owner string, t accountTicket, allowMobile bool, login accountOwner, peers *accountPeers) error {
	receiver, err := currentHostReceiver(startup, dir, owner, t, login, false)
	if err != nil {
		return err
	}
	switch receiver {
	case accountReceiverNative:
		p, err := mountHostTicket(lifetime, startup, dir, runtimeDir, endpoint, wd, t)
		if err == nil {
			p.owner, p.computer = owner, t.ComputerID
			peers.replaceNative(t.AuthorizedClientID, p)
		}
		return err
	case accountReceiverMobile:
		if allowMobile {
			return mountMobileHostTicket(lifetime, startup, dir, endpoint, owner, t, login, peers)
		}
	}
	return errors.New("account receiver is not available")
}

func mountHostTicket(ctx, startup context.Context, dir, runtimeDir, endpoint, wd string, t accountTicket) (accountPeer, error) {
	tmp, err := os.MkdirTemp(runtimeDir, "rcp-")
	if err != nil {
		return accountPeer{}, err
	}
	file := filepath.Join(tmp, "request.json")
	if err = save(file, t); err != nil {
		os.RemoveAll(tmp)
		return accountPeer{}, err
	}
	cfg := rcpTerminalConfig{Role: "daemon", AccountDir: dir, TicketFile: file, Endpoint: endpoint, WorkingDirectory: wd}
	link, err := mountRCP(ctx, startup, tmp, cfg)
	if err != nil {
		os.RemoveAll(tmp)
		return accountPeer{}, err
	}
	return accountPeer{link: link, generation: t.Generation, clientID: t.ClientDeviceID, ticket: t.ID, dir: tmp, expires: t.ExpiresAt}, nil
}
