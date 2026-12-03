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
	mu   sync.Mutex
	rows map[string]accountPeer
}

func (p *accountPeers) snapshot() map[string]accountPeer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return maps.Clone(p.rows)
}

func (p *accountPeers) replace(id string, next accountPeer) {
	p.mu.Lock()
	old, exists := p.rows[id]
	p.rows[id] = next
	p.mu.Unlock()
	if exists {
		old.close()
	}
}

func (p *accountPeers) retire(expired map[string]accountPeer) {
	p.mu.Lock()
	for id, peer := range expired {
		if p.rows[id].link != peer.link {
			delete(expired, id)
			continue
		}
		delete(p.rows, id)
		peer.link.stop()
	}
	p.mu.Unlock()
	for _, peer := range expired {
		peer.close()
	}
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
		for id, peer := range p.snapshot() {
			if entry.Name() == revokedNotice(peer.owner, peer.computer, id, peer.generation) {
				p.retire(map[string]accountPeer{id: peer})
			}
		}
		os.Remove(filepath.Join(dir, entry.Name()))
	}
}

func serveAccountSharing(ctx context.Context, dir, runtimeDir, endpoint string, changed <-chan struct{}) {
	peers := &accountPeers{rows: make(map[string]accountPeer)}
	var done chan struct{}
	var stop context.CancelFunc
	var connected *sharingHost
	defer func() {
		if done != nil {
			stop()
			<-done
		}
		peers.retire(peers.snapshot())
	}()
	tick := time.NewTicker(accountPoll)
	defer tick.Stop()
	lastOK := time.Now()
	var retryAt, started time.Time
	backoff := time.Second
	for ctx.Err() == nil {
		peers.retireConfirmed(dir)
		rows := peers.snapshot()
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
		for key, p := range rows {
			_, attachErr := os.Stat(filepath.Join(p.dir, "attached"))
			allowed := temporary || v.control != nil && p.owner == v.Owner && p.computer == v.control.ComputerID && slices.ContainsFunc(v.grants, func(d accountDevice) bool {
				return d.ID == key && d.Generation == p.generation && d.ClientDeviceID == p.clientID
			})
			if allowed && p.link.active(ctx) == nil && !(now.After(p.expires) && errors.Is(attachErr, os.ErrNotExist)) {
				delete(rows, key)
			}
		}
		peers.retire(rows)
		if done != nil && !temporary && (v.control == nil || v.Owner != connected.Owner || v.control.ComputerID != connected.ComputerID || v.control.Token.AccessToken != connected.Token.AccessToken) {
			stop()
		}
		if done == nil && v.control != nil && !now.Before(retryAt) {
			control, cancel := context.WithCancel(ctx)
			stop = cancel
			connected = v.control
			started = now
			done = make(chan struct{})
			go func(finished chan struct{}) {
				defer close(finished)
				defer cancel()
				_ = accountPresence(control, ctx, dir, runtimeDir, endpoint, v, peers)
			}(done)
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
			if v.control != nil && connected.Token.AccessToken == v.control.Token.AccessToken {
				retryAt = time.Now().Add(backoff)
				backoff = min(2*backoff, 30*time.Second)
			} else {
				retryAt = time.Time{}
				backoff = time.Second
			}
		}
	}
}

func accountPresence(parent, lifetime context.Context, dir, runtimeDir, endpoint string, v hostView, peers *accountPeers) error {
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
	var registered struct {
		Endpoint struct {
			ID        string `json:"id"`
			AccountID string `json:"accountId"`
		} `json:"endpoint"`
	}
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
		Type         string   `json:"type"`
		DeviceID     string   `json:"deviceId"`
		Endpoints    []string `json:"endpoints"`
		Capabilities []string `json:"capabilities"`
	}{"daemon.hello", state.ComputerID, []string{id}, []string{"control.heartbeat", "connection.result.v1"}}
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
			rows := peers.snapshot()
			code := ""
			if t.ComputerID != state.ComputerID || t.AccountID != registered.Endpoint.AccountID || !validSegment(t.ID) || !time.Now().Before(t.ExpiresAt) {
				code = "host_not_ready"
			} else if old, exists := rows[t.AuthorizedClientID]; exists && old.ticket == t.ID {
				continue
			} else if !exists && len(rows) >= maxAccountPeers {
				code = "host_not_ready"
			} else if err := hostTicket(ctx, dir, t, nil); err != nil {
				code = "host_not_ready"
			} else {
				p, err := mountHostTicket(lifetime, ctx, dir, runtimeDir, endpoint, wd, t)
				if err != nil {
					code = "host_not_ready"
				} else {
					p.owner, p.computer = v.Owner, state.ComputerID
					peers.replace(t.AuthorizedClientID, p)
				}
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
