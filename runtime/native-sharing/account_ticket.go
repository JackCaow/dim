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
	ID                 string          `json:"id"`
	AccountID          string          `json:"accountId"`
	ComputerID         string          `json:"computerId"`
	AuthorizedClientID string          `json:"authorizedClientId"`
	ClientDeviceID     string          `json:"clientDeviceId"`
	Generation         string          `json:"authorizationGeneration"`
	ClientKey          []byte          `json:"clientPublicKey"`
	HostKey            []byte          `json:"hostPublicKey"`
	Relay              string          `json:"relayUrl"`
	ExpiresAt          time.Time       `json:"expiresAt"`
	ClientPolicy       json.RawMessage `json:"clientPolicy"`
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
		if !bytes.Equal(ticket.HostKey, peer) || !bytes.Equal(ticket.ClientKey, own) || ticket.ClientDeviceID != clientID {
			return empty, errors.New("ticket belongs to another computer")
		}
	case "host-credential":
		role = "daemon"
		if op.Ticket == nil {
			return empty, errors.New("missing host connection request")
		}
		ticket = *op.Ticket
		peer = ticket.ClientKey
		if len(peer) != 32 || !bytes.Equal(ticket.HostKey, own) {
			return empty, errors.New("ticket belongs to another computer")
		}
		device, err := op.hostAuthorization(ctx, ticket)
		if err != nil {
			return empty, err
		}
		receiver, err := ticket.receiver(device)
		if err != nil {
			return empty, err
		}
		if receiver != accountReceiverNative {
			return empty, errors.New("mobile account receiver is unavailable")
		}
	default:
		return empty, errors.New("unknown credential role")
	}
	if !validSegment(ticket.ID) || ticket.AccountID == "" || ticket.ComputerID != op.ComputerID || ticket.AuthorizedClientID == "" || op.AuthorizedClientID != "" && ticket.AuthorizedClientID != op.AuthorizedClientID || ticket.Generation != op.Generation || !time.Now().Before(ticket.ExpiresAt) || len(ticket.ClientPolicy) > 0 && string(ticket.ClientPolicy) != "null" {
		return empty, errors.New("invalid or expired connection ticket")
	}
	address, err := ticket.relayAddress(role)
	if err != nil {
		return empty, err
	}
	remote, err := ecdh.X25519().NewPublicKey(peer)
	if err != nil {
		return empty, errors.New("invalid remote device key")
	}
	if _, err = key.ECDH(remote); err != nil {
		return empty, errors.New("invalid remote device key")
	}
	binding, _ := json.Marshal([]string{ticket.AccountID, ticket.ComputerID, ticket.AuthorizedClientID, ticket.Generation, ticket.ID})
	digest := sha256.Sum256(binding)
	return rcp.Credentials{Role: role, Address: address, GrantID: op.Generation, Binding: digest[:], PrivateKey: key.Bytes(), PeerKey: peer, ExpiresAt: ticket.ExpiresAt}, nil
}

func (t accountTicket) relayAddress(role string) (string, error) {
	base, err := url.Parse(t.Relay)
	if err != nil || base.User != nil || base.Hostname() == "" || base.RawQuery != "" || base.Fragment != "" || !(base.Scheme == "wss" || base.Scheme == "ws" && net.ParseIP(base.Hostname()).IsLoopback()) {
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
