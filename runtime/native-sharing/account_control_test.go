package main

import (
	"context"
	"testing"
	"time"
)

func TestAccountPollFencesMobilePromotion(t *testing.T) {
	for _, test := range []struct {
		name        string
		generation  string
		replacement bool
		wantClosed  bool
	}{
		{name: "current attached ticket survives expiry", generation: "generation"},
		{name: "newly promoted ticket still obeys revoked grant", generation: "changed", wantClosed: true},
		{name: "older poll cannot retire a replacement", generation: "changed", replacement: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			peers := accountPeers{active: make(map[string]accountPeer), pending: make(map[string]accountPeer)}
			makePeer := func() accountPeer {
				ctx, stop := context.WithCancel(t.Context())
				done := make(chan struct{})
				go func() { <-ctx.Done(); close(done) }()
				p := accountPeer{
					link: &linkHost{stop: stop, done: done}, mobile: &mobileRelay{},
					owner: "account", computer: "host", clientID: "installation", generation: "generation",
					expires: time.Now().Add(-time.Second),
				}
				t.Cleanup(p.close)
				return p
			}
			first := makePeer()
			peers.stage("grant", first)
			inFlight := peers.snapshot()
			first.mobile.attached.Store(true)
			if !peers.promote("grant", first) {
				t.Fatal("the staged peer should be promoted")
			}
			active := first
			if test.replacement {
				active = makePeer()
				active.mobile.attached.Store(true)
				peers.stage("grant", active)
				if !peers.promote("grant", active) {
					t.Fatal("the replacement should be promoted")
				}
			}
			current := hostView{Owner: "account", control: &sharingHost{ComputerID: "host"}, grants: []accountDevice{{ID: "grant", ClientDeviceID: "installation", Generation: test.generation}}}
			peers.retireUnavailable(t.Context(), inFlight, current, true, false)
			if err := active.link.active(t.Context()); (err != nil) != test.wantClosed {
				t.Fatalf("poll left the promoted receiver in the wrong state: %v", err)
			}
		})
	}
}
