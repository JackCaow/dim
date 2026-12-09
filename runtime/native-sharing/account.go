package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"

	"github.com/arcships/rutis-network/link/rcp"
	"github.com/gofrs/flock"
)

// accountOperation is the local account owner's request over a private pipe.
type accountOperation struct {
	Identity           string         `json:"-"`
	Admitted           bool           `json:"-"`
	Action             string         `json:"action"`
	Manager            string         `json:"manager"`
	AccessToken        string         `json:"accessToken"`
	Generation         string         `json:"generation,omitempty"`
	Ticket             *accountTicket `json:"ticket,omitempty"`
	ComputerID         string         `json:"computerId,omitempty"`
	AuthorizedClientID string         `json:"authorizedClientId,omitempty"`
	Code               string         `json:"code,omitempty"`
}

type registeredDevice struct {
	ID string `json:"id"`
}

type accountInvitation struct {
	QRPayload string    `json:"qrPayload"`
	DeviceID  string    `json:"deviceId"`
	PairCode  string    `json:"pairCode"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type accountDevice struct {
	ID               string `json:"id"`
	DeviceID         string `json:"deviceId"`
	ClientDeviceID   string `json:"clientDeviceId"`
	ClientDeviceName string `json:"clientDeviceName"`
	Generation       string `json:"generation"`
	Platform         string `json:"platform,omitempty"`
}

func deviceExchangeKey(dir string) (*ecdh.PrivateKey, error) {
	path := filepath.Join(dir, "rcp-key.json")
	lock := flock.New(filepath.Join(dir, "rcp-key.lock"))
	if err := lock.Lock(); err != nil {
		return nil, err
	}
	defer lock.Unlock()
	var stored struct {
		Version int    `json:"version"`
		Key     []byte `json:"key"`
	}
	curve := ecdh.X25519()
	err := load(path, &stored)
	if err == nil {
		if stored.Version != 1 {
			return nil, errors.New("unsupported RCP device key format")
		}
		return curve.NewPrivateKey(stored.Key)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	key, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	stored.Version, stored.Key = 1, key.Bytes()
	return key, writeJSON(path, stored, replaceDurably)
}

func accountControl(ctx context.Context, dir string, input io.Reader, output io.Writer) error {
	var op accountOperation
	decoder := json.NewDecoder(io.LimitReader(input, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&op); err != nil {
		return errors.New("invalid local account request")
	}
	if op.Action != "host-credential" || op.Ticket == nil {
		return errors.New("expected a host connection ticket")
	}
	_, err := hostSession(ctx, dir, []string{op.Action}, &op, func(grant rcp.Credentials) error { return json.NewEncoder(output).Encode(grant) }, readHostLogin)
	return err
}

var errManagerUnavailable = errors.New("remote manager is unavailable")

type managerRefusal struct {
	action string
	status int
}

func (e managerRefusal) Error() string {
	return fmt.Sprintf("remote manager refused %s (HTTP %d)", e.action, e.status)
}

func (op accountOperation) call(ctx context.Context, method string, segments []string, query url.Values, request, result any) error {
	base, err := url.Parse(op.Manager)
	if err != nil || !trustedEndpoint(op.Manager) || strings.TrimSpace(op.AccessToken) == "" {
		return errors.New("invalid account manager or missing remote authorization")
	}

	httpClient := accountHTTPClient()
	for _, id := range segments {
		if !validSegment(id) {
			return errors.New("invalid account operation target")
		}
	}
	addr := base.JoinPath(append([]string{"v1", "remote"}, segments...)...)
	addr.RawQuery = query.Encode()
	var body io.Reader
	if request != nil {
		data, err := json.Marshal(request)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, addr.String(), body)
	if err != nil {
		return errors.New("invalid account manager request")
	}
	req.Header.Set("Authorization", "Bearer "+op.AccessToken)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := httpClient.Do(req)
	if err != nil {
		return errManagerUnavailable
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return managerRefusal{op.Action, res.StatusCode}
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(result); err != nil {
		return errors.New("invalid remote manager response")
	}
	return nil
}

func validSegment(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/%\\?#") && strings.IndexFunc(id, unicode.IsControl) < 0
}

func (op accountOperation) revoke(ctx context.Context, client accountDevice, operationID string) error {
	request := struct {
		ClientDeviceID     string `json:"clientDeviceId"`
		ExpectedGeneration string `json:"expectedGeneration"`
		OperationID        string `json:"operationId"`
	}{client.ClientDeviceID, client.Generation, operationID}
	var reply struct {
		OK          bool   `json:"ok"`
		OperationID string `json:"operationId"`
	}
	if err := op.call(ctx, http.MethodDelete, []string{"devices", op.ComputerID, "authorization"}, nil, request, &reply); err != nil {
		var refused managerRefusal
		if errors.As(err, &refused) && refused.status == http.StatusConflict {
			return errors.New("this device authorization changed")
		}
		return err
	}
	if !reply.OK || reply.OperationID != operationID {
		return errors.New("device was not revoked")
	}
	return nil
}

func (op accountOperation) authorizedClients(ctx context.Context) ([]accountDevice, error) {
	var reply struct {
		AuthorizedClients []accountDevice `json:"authorizedClients"`
	}
	if err := op.call(ctx, http.MethodGet, []string{"devices", op.ComputerID, "authorized-clients"}, nil, nil, &reply); err != nil {
		return nil, err
	}
	if reply.AuthorizedClients == nil {
		return nil, errors.New("missing authorized devices")
	}
	for _, device := range reply.AuthorizedClients {
		if device.DeviceID != op.ComputerID || device.ID == "" || device.Generation == "" {
			return nil, errors.New("invalid authorized device")
		}
	}
	return reply.AuthorizedClients, nil
}

func installationID(public []byte) string {
	sum := sha256.Sum256(public)
	return "dim-" + hex.EncodeToString(sum[:])
}

func claimAccountInvitation(ctx context.Context, dir string, op accountOperation) (accountDevice, error) {
	s, err := readSettings(dir)
	if err != nil {
		return accountDevice{}, err
	}
	key, err := deviceExchangeKey(dir)
	if err != nil {
		return accountDevice{}, err
	}
	type claim struct {
		ClientDeviceID   string `json:"clientDeviceId"`
		ClientDeviceName string `json:"clientDeviceName"`
	}
	request := claim{installationID(key.PublicKey().Bytes()), s.Name}
	var reply struct {
		AuthorizedClient accountDevice `json:"authorizedClient"`
	}
	if err := op.call(ctx, http.MethodPost, []string{"pair-intents", op.Code, "claim"}, nil, request, &reply); err != nil {
		return accountDevice{}, err
	}
	device := reply.AuthorizedClient
	if device.ClientDeviceID != request.ClientDeviceID || device.DeviceID == "" || device.ID == "" || device.Generation == "" {
		return accountDevice{}, errors.New("invalid claimed authorization")
	}
	return device, nil
}

func (op accountOperation) register(ctx context.Context, dir string) (registeredDevice, error) {
	type registration struct {
		StableDeviceID string `json:"stableDeviceId"`
		Name           string `json:"name"`
		Platform       string `json:"platform"`
		PublicKey      string `json:"publicKey"`
		HostPublicKey  string `json:"hostPublicKey"`
	}
	var reply struct {
		Device registeredDevice `json:"device"`
	}
	s, err := editSettings(dir, func(s *settings) error {
		if s.Identity.Seed != nil {
			return nil
		}
		id, err := newIdentity()
		if err == nil {
			s.Identity = id
		}
		return err
	})
	if err != nil {
		return registeredDevice{}, err
	}
	key, err := deviceExchangeKey(dir)
	if err != nil {
		return registeredDevice{}, err
	}
	platform := runtime.GOOS
	if platform == "windows" {
		platform = "win32"
	}
	instance := ed25519.NewKeyFromSeed(s.Identity.Seed).Public().(ed25519.PublicKey)
	err = op.call(ctx, http.MethodPost, []string{"devices", "register"}, nil, registration{installationID(instance), s.Name, platform, base64.StdEncoding.EncodeToString(instance), base64.StdEncoding.EncodeToString(key.PublicKey().Bytes())}, &reply)
	if err != nil {
		return registeredDevice{}, err
	}
	if reply.Device.ID == "" {
		return registeredDevice{}, errors.New("missing registered computer")
	}
	return reply.Device, nil
}

func (op accountOperation) invite(ctx context.Context) (accountInvitation, error) {
	var reply struct {
		PairIntent accountInvitation `json:"pairIntent"`
	}
	if err := op.call(ctx, http.MethodPost, []string{"devices", op.ComputerID, "pair-intents"}, nil, nil, &reply); err != nil {
		return accountInvitation{}, err
	}
	if reply.PairIntent.DeviceID != op.ComputerID || reply.PairIntent.PairCode == "" || !time.Now().Before(reply.PairIntent.ExpiresAt) {
		return accountInvitation{}, errors.New("invalid device invitation")
	}
	return reply.PairIntent, nil
}
