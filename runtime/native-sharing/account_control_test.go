package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testMobileAccountPeer(t *testing.T, expires time.Time) accountPeer {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { <-ctx.Done(); close(done) }()
	p := accountPeer{
		link: &linkHost{stop: stop, done: done}, mobile: &mobileRelay{},
		owner: "account", computer: "host", clientID: "installation", generation: "generation", expires: expires,
	}
	t.Cleanup(p.close)
	return p
}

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
			expired := time.Now().Add(-time.Second)
			first := testMobileAccountPeer(t, expired)
			if !peers.stage("grant", first) {
				t.Fatal("the first peer should be staged")
			}
			inFlight := peers.snapshot()
			first.mobile.attached.Store(true)
			if err := peers.promote("grant", first, func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			active := first
			if test.replacement {
				active = testMobileAccountPeer(t, expired)
				active.mobile.attached.Store(true)
				if !peers.stage("grant", active) {
					t.Fatal("the replacement should be staged")
				}
				if err := peers.promote("grant", active, func() error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
			current := hostView{Owner: "account", control: &sharingHost{ComputerID: "host"}, grants: []accountDevice{{ID: "grant", ClientDeviceID: "installation", Generation: test.generation}}}
			peers.retireUnavailable(t.Context(), inFlight, current, sharingHost{MobileEnabled: true}, false)
			if err := active.link.active(t.Context()); (err != nil) != test.wantClosed {
				t.Fatalf("poll left the promoted receiver in the wrong state: %v", err)
			}
		})
	}
}

func TestFirstMobilePingReservesItsPendingInstance(t *testing.T) {
	for _, test := range []struct {
		name    string
		err     error
		retired bool
	}{
		{name: "successful write"},
		{name: "failed write", err: context.DeadlineExceeded},
		{name: "retired during write", retired: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			peers := accountPeers{active: make(map[string]accountPeer), pending: make(map[string]accountPeer)}
			expires := time.Now().Add(time.Minute)
			previous := testMobileAccountPeer(t, expires)
			if !peers.stage("grant", previous) {
				t.Fatal("could not stage the previous receiver")
			}
			if err := peers.promote("grant", previous, func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			pending := testMobileAccountPeer(t, time.Now().Add(-time.Second))
			if !peers.stage("grant", pending) {
				t.Fatal("could not stage a replacement for the active receiver")
			}
			writing, finish := make(chan struct{}), make(chan struct{})
			finished := make(chan error, 1)
			go func() {
				finished <- peers.promote("grant", pending, func() error {
					close(writing)
					select {
					case <-finish:
						return test.err
					case <-t.Context().Done():
						return t.Context().Err()
					}
				})
			}()
			<-writing
			competing := testMobileAccountPeer(t, expires)
			unrelated := testMobileAccountPeer(t, expires)
			changed := make(chan bool, 1)
			go func() { changed <- !peers.stage("grant", competing) && peers.stage("other", unrelated) }()
			select {
			case ok := <-changed:
				if !ok {
					t.Fatal("the write must exclude only the competing candidate")
				}
			case <-time.After(time.Second):
				t.Fatal("a blocked ping interrupted an unrelated grant")
			}
			if test.retired {
				peers.retire(func(_ string, peer accountPeer) bool { return peer.link == pending.link })
			} else {
				// A poll must let the reserved write's deadline decide whether it succeeded.
				inFlight := accountPeerSnapshot{pending: map[string]accountPeer{"grant": pending}}
				current := hostView{Owner: "account", control: &sharingHost{ComputerID: "host"}, grants: []accountDevice{{ID: "grant", ClientDeviceID: "installation", Generation: "generation"}}}
				peers.retireUnavailable(t.Context(), inFlight, current, sharingHost{MobileEnabled: true}, false)
			}
			close(finish)
			err := <-finished
			if test.retired {
				if err == nil {
					t.Fatal("published a retired candidate")
				}
			} else if !errors.Is(err, test.err) {
				t.Fatalf("wrong confirmation result: %v", err)
			}
			want := pending
			if test.err != nil || test.retired {
				want = previous
			}
			current := peers.snapshot()
			if current.active["grant"].link != want.link || current.pending["grant"].link != nil || !peers.stage("grant", competing) {
				t.Fatal("confirmation should settle its reservation and leave the correct receiver active")
			}
		})
	}
}
