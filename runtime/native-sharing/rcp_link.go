package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/arcships/rutis-network/link/lifecycle"
	"github.com/arcships/rutis/go/rutis"
)

type rcpLinkConfig struct {
	LinkID            string `json:"linkId"`
	MaxMessage        int    `json:"maxMessage"`
	CredentialService string `json:"credentialService"`
	LifecycleService  string `json:"lifecycleService"`
}

type rcpMonitorConfig struct {
	Host bool `json:"host"`
}
type rcpMonitor struct {
	cfg    rcpMonitorConfig
	events struct {
		WaitEvents func(context.Context, lifecycle.Cursor) (lifecycle.Batch, error)
	}
}

var rcpMonitorRow = rutis.Define(rutis.Plugin[rcpMonitorConfig]{Name: "dim-rcp-monitor", Inject: []string{"accountLink"}, Provides: rutis.Provides{"rcpDevice": rutis.MethodsOf[*rcpMonitor]()}, Apply: func(row *rutis.Ctx, cfg rcpMonitorConfig) error {
	m := &rcpMonitor{cfg: cfg}
	if err := row.Use("accountLink", &m.events); err != nil {
		return err
	}
	row.Provide("rcpDevice", m)
	return nil
}})

func (m *rcpMonitor) Wait(ctx context.Context) error {
	var cur lifecycle.Cursor
	attached, refusals := false, 0
	for {
		b, err := m.events.WaitEvents(ctx, cur)
		if err != nil {
			return err
		}
		if cur.Instance == "" {
			cur.Instance = b.Cursor.Instance
			continue
		}
		cur = b.Cursor
		if b.Ended || b.Gap {
			return errors.New("RCP link ended")
		}
		for _, e := range b.Events {
			if e.Stage == "attached" {
				attached = true
				refusals = 0
			}
			if e.Stage != "ended" {
				continue
			}
			if m.cfg.Host && attached {
				return nil
			}
			switch e.Reason {
			case "credential-rejected", "credential-expired":
				refusals++
				if refusals >= 2 {
					return errors.New("device authorization refused")
				}
			case "version-mismatch":
				return errors.New("incompatible RCP version")
			case "replaced", "refused", "invalid-frame", "done", "closed":
				return errors.New("RCP session closed")
			}
		}
	}
}

func mountRCP(ctx, startup context.Context, dir string, cfg rcpTerminalConfig) (*linkHost, error) {
	isolate := map[string]string{"rutis/sessions": "device", "accountCredentials": "device", "accountLink": "device"}
	rows := []linkRow{
		{ID: "terminal", Name: "go:dim-rcp-sessions", Isolate: isolate, Config: cfg},
		{ID: "link", Name: "go:link-rcp", Isolate: isolate, Inject: []string{"rutis/sessions", "accountCredentials"}, Config: rcpLinkConfig{"device", 256 << 10, "accountCredentials", "accountLink"}},
		{ID: "monitor", Name: "go:dim-rcp-monitor", Isolate: isolate, Config: rcpMonitorConfig{cfg.Role == "daemon"}},
	}
	return mountLink(ctx, startup, dir, "rcp", rows, true, "")
}

type accountPeer struct {
	link                                               *linkHost
	mobile                                             *mobileRelay
	owner, computer, generation, clientID, ticket, dir string
	expires                                            time.Time
	confirming                                         bool
}

func (p accountPeer) close() {
	if p.link != nil {
		p.link.close()
		os.RemoveAll(p.dir)
	}
}

func (p accountPeer) attached() bool {
	if p.mobile != nil {
		return p.mobile.attached.Load()
	}
	_, err := os.Stat(filepath.Join(p.dir, "attached"))
	return !errors.Is(err, os.ErrNotExist)
}

func storedController(dir string) (controllerGrant, error) {
	var grant controllerGrant
	err := load(filepath.Join(dir, "rcp-controller.json"), &grant)
	return grant, err
}

func connectAccount(parent context.Context, dir, id, pin string, args []string, request *tunnelRequest) error {
	if !validSegment(id) {
		return errors.New("invalid account computer")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	startup, finish := context.WithTimeout(ctx, connectTimeout)
	defer finish()
	var reply controllerReply
	var err error
	for delay := 250 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		reply, err = savedController(startup, dir, "target", id, "", pin)
		if !temporaryAccountError(err) {
			break
		}
		select {
		case <-startup.Done():
			return errAccountUnavailable
		case <-time.After(delay):
		}
	}
	if err != nil {
		return err
	}
	target := reply.target
	tmp, ep, err := tunnelEndpoint()
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	cfg := rcpTerminalConfig{Role: "client", AccountDir: dir, ComputerID: id, Generation: target.Generation, Identity: installationID(target.Host.HostKey), Endpoint: ep, Ready: filepath.Join(tmp, "ready")}
	link, err := mountRCP(ctx, startup, tmp, cfg)
	if err != nil {
		return err
	}
	defer link.close()
	go func() {
		lastOK := time.Now()
		tick := time.NewTicker(accountPoll)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-link.done:
				return
			case <-tick.C:
			}
			check, end := context.WithTimeout(ctx, accountCheckTimeout)
			live, err := savedController(check, dir, "target", id, target.Generation, cfg.Identity)
			end()
			if temporaryAccountError(err) && time.Since(lastOK) < accountGrace {
				continue
			}
			if err != nil || live.principal != reply.principal {
				cancel()
				return
			}
			lastOK = time.Now()
		}
	}()
	info, err := link.waitForTerminal(startup, tmp)
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("the shared computer is not ready; try again")
	}
	if err != nil {
		return err
	}
	return useTunnel(ctx, link, tunnelReady{info, ep, cfg.Identity, "rcp://" + id}, args, request)
}
