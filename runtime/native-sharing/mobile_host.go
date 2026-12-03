package main

import (
	"context"
	"errors"
)

func probeMobileBackend(ctx context.Context, endpoint string) bool {
	probe, cancel := context.WithTimeout(ctx, accountCheckTimeout)
	defer cancel()
	backend, err := openMobileBackend(probe, mobileBackendDialer(probe, endpoint))
	if err != nil {
		return false
	}
	backend.conn.Close()
	return true
}

func mountMobileHostTicket(lifetime, startup context.Context, dir, endpoint, owner string, t accountTicket, login accountOwner, peers *accountPeers) error {
	key, err := deviceExchangeKey(dir)
	if err != nil {
		return err
	}
	mobile, err := mountMobileRelay(startup, t, key)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(lifetime)
	link := &linkHost{stop: stop, done: make(chan struct{})}
	peer := accountPeer{link: link, mobile: mobile, owner: owner, computer: t.ComputerID, generation: t.Generation, clientID: t.ClientDeviceID, ticket: t.ID, expires: t.ExpiresAt}
	if !peers.stage(t.AuthorizedClientID, peer) {
		stop()
		mobile.socket.Close()
		return errors.New("mobile grant is confirming another connection")
	}
	go func() {
		defer close(link.done)
		defer stop()
		link.err = mobile.serve(ctx, func(ctx context.Context) error {
			receiver, err := currentHostReceiver(ctx, dir, owner, t, login)
			if err != nil {
				return err
			}
			if receiver != accountReceiverMobile {
				return errors.New("mobile ticket receiver changed")
			}
			return nil
		}, mobileBackendDialer(ctx, endpoint), func(firstPing func() error) error {
			return peers.promote(t.AuthorizedClientID, peer, firstPing)
		})
	}()
	return nil
}
