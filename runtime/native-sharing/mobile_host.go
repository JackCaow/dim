package main

import (
	"context"
	"errors"
)

func probeMobileBackend(ctx context.Context, endpoint string) (bool, bool) {
	probe, cancel := context.WithTimeout(ctx, accountCheckTimeout)
	defer cancel()
	backend, err := openMobileBackend(probe, mobileBackendDialer(probe, endpoint))
	if err != nil {
		return false, false
	}
	backend.conn.Close()
	return true, backend.mobileRead && backend.modelQuery
}

func mountMobileHostTicket(lifetime, startup context.Context, dir, endpoint, owner string, t accountTicket, login accountOwner, peers *accountPeers) error {
	var checkPolicy mobilePolicyCheck
	if t.ClientPolicy != nil {
		checkPolicy = func(ctx context.Context) (accountIOSEligibility, error) {
			return readIOSMobileEligibility(ctx, dir, owner, t)
		}
		if _, err := checkPolicy(startup); err != nil {
			return err
		}
	}
	key, err := deviceExchangeKey(dir)
	if err != nil {
		return err
	}
	mobile, err := mountMobileRelay(startup, t, key)
	if err != nil {
		return err
	}
	authorize := func(ctx context.Context, admitted bool) error {
		check, cancel := context.WithTimeout(ctx, accountCheckTimeout)
		defer cancel()
		receiver, err := currentHostReceiver(check, dir, owner, t, login, admitted)
		if err != nil {
			return err
		}
		if receiver != accountReceiverMobile {
			return errors.New("mobile ticket receiver changed")
		}
		return nil
	}
	if t.ClientPolicy == nil {
		store := newMobileInputStore(dir, t)
		mobile.input = &store
		mobile.inputAuthorize = func(ctx context.Context) error {
			return authorize(ctx, true)
		}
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
			return authorize(ctx, false)
		}, checkPolicy, mobileBackendDialer(ctx, endpoint), func(firstPing func() error) error {
			return peers.promote(t.AuthorizedClientID, peer, firstPing)
		})
	}()
	return nil
}
