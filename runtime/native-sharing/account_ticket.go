package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/arcships/rutis-network/link/rcp"
)

type accountTicket struct {
	ID                 string            `json:"id"`
	AccountID          string            `json:"accountId"`
	ComputerID         string            `json:"computerId"`
	AuthorizedClientID string            `json:"authorizedClientId"`
	ClientDeviceID     string            `json:"clientDeviceId"`
	Generation         string            `json:"authorizationGeneration"`
	ClientKey          []byte            `json:"clientPublicKey"`
	HostKey            []byte            `json:"hostPublicKey"`
	Relay              string            `json:"relayUrl"`
	ExpiresAt          time.Time         `json:"expiresAt"`
	ClientPolicy       *accountIOSPolicy `json:"clientPolicy"`
}

type accountReceiver uint8

const (
	accountReceiverNative accountReceiver = iota + 1
	accountReceiverMobile
)

func (op accountOperation) hostAuthorization(ctx context.Context, ticket accountTicket) (accountDevice, error) {
	if ticket.ComputerID != op.ComputerID || ticket.AuthorizedClientID != op.AuthorizedClientID || ticket.Generation != op.Generation || ticket.ClientDeviceID == "" {
		return accountDevice{}, errors.New("connection ticket does not match the requested authorization")
	}
	devices, err := op.authorizedClients(ctx)
	if err != nil {
		return accountDevice{}, err
	}
	for _, device := range devices {
		if device.ID == ticket.AuthorizedClientID && device.Generation == ticket.Generation && device.ClientDeviceID == ticket.ClientDeviceID {
			return device, nil
		}
	}
	return accountDevice{}, errors.New("connecting device is no longer authorized")
}

func (t accountTicket) receiver(device accountDevice) (accountReceiver, error) {
	if policy := t.ClientPolicy; policy != nil &&
		(device.Platform != "ios" || !knownIOSPolicy(policy.Name) || policy.Issuer == "" || policy.Subject != t.AccountID) {
		return 0, errIOSMobilePolicy
	}
	stableKey := installationID(t.ClientKey) == device.ClientDeviceID
	switch device.Platform {
	case "":
		if stableKey {
			return accountReceiverNative, nil
		}
	case "android", "ios":
		if !stableKey {
			return accountReceiverMobile, nil
		}
	}
	return 0, errors.New("authorization does not identify a compatible account receiver")
}

func (op accountOperation) validateTicket(t accountTicket) error {
	if !validSegment(t.ID) || t.AccountID == "" || t.ComputerID != op.ComputerID || t.AuthorizedClientID == "" || op.AuthorizedClientID != "" && t.AuthorizedClientID != op.AuthorizedClientID || t.Generation != op.Generation || !op.Admitted && !time.Now().Before(t.ExpiresAt) {
		return errors.New("invalid or expired connection ticket")
	}
	return nil
}

func (op accountOperation) hostReceiver(ctx context.Context, key *ecdh.PrivateKey, t accountTicket) (accountReceiver, error) {
	if err := op.validateTicket(t); err != nil {
		return 0, err
	}
	if !bytes.Equal(t.HostKey, key.PublicKey().Bytes()) {
		return 0, errors.New("ticket belongs to another computer")
	}
	if _, err := t.relayAddress("daemon"); err != nil {
		return 0, err
	}
	if _, err := accountTicketSecret(key, t.ClientKey); err != nil {
		return 0, err
	}
	device, err := op.hostAuthorization(ctx, t)
	if err != nil {
		return 0, err
	}
	return t.receiver(device)
}

type accountComputer struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	HostKey []byte `json:"hostPublicKey"`
}

func (op accountOperation) computers(ctx context.Context, clientID string) ([]accountComputer, error) {
	var reply struct {
		Devices []accountComputer `json:"devices"`
	}
	if err := op.call(ctx, http.MethodGet, []string{"devices"}, url.Values{"clientDeviceId": {clientID}}, nil, &reply); err != nil {
		return nil, err
	}
	if reply.Devices == nil {
		return nil, errors.New("missing shared computers")
	}
	for _, host := range reply.Devices {
		if !validSegment(host.ID) || !validName(host.Name) || len(host.HostKey) != 32 {
			return nil, errors.New("invalid shared computer")
		}
	}
	return reply.Devices, nil
}

func accountCredential(ctx context.Context, dir string, op accountOperation) (rcp.Credentials, error) {
	var empty rcp.Credentials
	if !validSegment(op.ComputerID) || op.Action == "host-credential" && (op.Generation == "" || op.AuthorizedClientID == "") {
		return empty, errors.New("missing device authorization")
	}
	key, err := deviceExchangeKey(dir)
	if err != nil {
		return empty, err
	}
	own := key.PublicKey().Bytes()
	var ticket accountTicket
	var peer []byte
	var role string
	switch op.Action {
	case "client-credential":
		role = "client"
		clientID := installationID(own)
		target, err := op.accountTarget(ctx, clientID)
		if err != nil {
			return empty, err
		}
		peer, op.Generation = target.Host.HostKey, target.Generation
		request := struct {
			ComputerID     string `json:"computerId"`
			ClientDeviceID string `json:"clientDeviceId"`
			ClientKey      []byte `json:"clientPublicKey"`
		}{op.ComputerID, clientID, own}
		var answer struct {
			Ticket accountTicket `json:"ticket"`
		}
		if err = op.call(ctx, http.MethodPost, []string{"connections"}, url.Values{"awaitHostReady": {"true"}}, request, &answer); err != nil {
			return empty, err
		}
		ticket = answer.Ticket
		if ticket.ClientPolicy != nil {
			return empty, errIOSMobilePolicy
		}
		if !bytes.Equal(ticket.HostKey, peer) || !bytes.Equal(ticket.ClientKey, own) || ticket.ClientDeviceID != clientID {
			return empty, errors.New("ticket belongs to another computer")
		}
		if err := op.validateTicket(ticket); err != nil {
			return empty, err
		}
		if _, err := accountTicketSecret(key, peer); err != nil {
			return empty, err
		}
	case "host-credential":
		role = "daemon"
		if op.Ticket == nil {
			return empty, errors.New("missing host connection request")
		}
		ticket = *op.Ticket
		peer = ticket.ClientKey
		receiver, err := op.hostReceiver(ctx, key, ticket)
		if err != nil {
			return empty, err
		}
		if receiver != accountReceiverNative {
			return empty, errors.New("mobile account receiver is unavailable")
		}
	default:
		return empty, errors.New("unknown credential role")
	}
	address, err := ticket.relayAddress(role)
	if err != nil {
		return empty, err
	}
	binding, _ := json.Marshal([]string{ticket.AccountID, ticket.ComputerID, ticket.AuthorizedClientID, ticket.Generation, ticket.ID})
	digest := sha256.Sum256(binding)
	return rcp.Credentials{Role: role, Address: address, GrantID: op.Generation, Binding: digest[:], PrivateKey: key.Bytes(), PeerKey: peer, ExpiresAt: ticket.ExpiresAt}, nil
}

func accountTicketSecret(key *ecdh.PrivateKey, peer []byte) ([]byte, error) {
	remote, err := ecdh.X25519().NewPublicKey(peer)
	if err != nil {
		return nil, errors.New("invalid remote device key")
	}
	secret, err := key.ECDH(remote)
	if err != nil {
		return nil, errors.New("invalid remote device key")
	}
	return secret, nil
}

func (t accountTicket) relayAddress(role string) (string, error) {
	base, err := url.Parse(t.Relay)
	if err != nil || base.User != nil || base.Hostname() == "" || base.ForceQuery || base.RawQuery != "" || base.Fragment != "" {
		return "", errors.New("invalid ticket relay address")
	}
	switch base.Scheme {
	case "https", "wss":
		base.Scheme = "wss"
	case "http", "ws":
		if !net.ParseIP(base.Hostname()).IsLoopback() {
			return "", errors.New("ticket relay requires TLS")
		}
		base.Scheme = "ws"
	default:
		return "", errors.New("invalid ticket relay address")
	}
	address := base.JoinPath("connect", t.ID)
	address.RawQuery = url.Values{"ticket": {t.ID}, "role": {role}}.Encode()
	return address.String(), nil
}

type accountTarget struct {
	Host       accountComputer
	Generation string
}

func (op accountOperation) accountTarget(ctx context.Context, clientID string) (accountTarget, error) {
	hosts, err := op.computers(ctx, clientID)
	if err != nil {
		return accountTarget{}, err
	}
	for _, h := range hosts {
		if h.ID != op.ComputerID {
			continue
		}
		if op.Identity != "" && installationID(h.HostKey) != op.Identity {
			break
		}
		var current struct {
			Authorization *struct {
				Generation string `json:"generation"`
			} `json:"authorization"`
		}
		if err = op.call(ctx, http.MethodGet, []string{"devices", op.ComputerID, "authorization"}, url.Values{"clientDeviceId": {clientID}}, nil, &current); err != nil {
			return accountTarget{}, err
		}
		if current.Authorization == nil || current.Authorization.Generation == "" || op.Generation != "" && current.Authorization.Generation != op.Generation {
			break
		}
		return accountTarget{h, current.Authorization.Generation}, nil
	}
	return accountTarget{}, errors.New("shared computer authorization changed")
}
