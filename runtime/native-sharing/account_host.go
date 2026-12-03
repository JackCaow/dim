package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/arcships/rutis-network/link/rcp"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/gofrs/flock"
	"golang.org/x/oauth2"
)

type hostLogin struct {
	Available                                                bool
	IOSEligibilityAvailable                                  bool
	Owner, Display, Issuer, Subject, Manager, DelegationCode string
	Host                                                     *hostClient
}
type hostClient struct {
	ClientID string
	Scopes   []string
}

type delegationRequest struct {
	Owner      string `json:"owner,omitempty"`
	Challenge  string `json:"challenge,omitempty"`
	DeviceName string `json:"deviceName,omitempty"`
}

func readHostLogin(ctx context.Context, dir string, request delegationRequest) (hostLogin, error) {
	var login hostLogin
	err := callAccountOwner(ctx, dir, request, &login)
	return login, err
}

func callAccountOwner(ctx context.Context, dir string, request, reply any) error {
	data, err := json.Marshal(request)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, sibling("dimcode"), "sharing-account-owner", filepath.Dir(filepath.Dir(dir)))
	cmd.Stdin = bytes.NewReader(data)
	out, err := cmd.Output()
	if err != nil {
		return errAccountUnavailable
	}
	if err = json.Unmarshal(out, reply); err != nil {
		return errors.New("invalid local account response")
	}
	return nil
}

type sharingHost struct {
	Version                                               int `json:"version"`
	Owner, Issuer, Subject, Manager, ClientID, ComputerID string
	Enabled                                               bool
	MobileEnabled                                         bool     `json:"mobileEnabled,omitempty"`
	MobileIOSPolicies                                     []string `json:"mobileIOSPolicies,omitempty"`
	Scopes                                                []string
	Token                                                 oauth2.Token
	Pending                                               *oauth2.Token `json:"pending,omitempty"`
}
type authorizedDevice struct {
	ID         string `json:"id"`
	Label      string `json:"label"`
	Generation string `json:"generation"`
}
type hostView struct {
	control                 *sharingHost
	iosEligibilityAvailable bool
	grants                  []accountDevice
	receiver                accountReceiver
	Changed                 bool               `json:"changed,omitempty"`
	Available               bool               `json:"available"`
	Account                 string             `json:"account,omitempty"`
	Owner                   string             `json:"owner,omitempty"`
	Enabled                 bool               `json:"enabled"`
	MobileEnabled           bool               `json:"mobileEnabled,omitempty"`
	Authorized              bool               `json:"authorized"`
	Devices                 []authorizedDevice `json:"devices,omitempty"`
	Invitation              *accountInvitation `json:"invitation,omitempty"`
}

type accountOwner func(context.Context, string, delegationRequest) (hostLogin, error)

func hostToken(ctx context.Context, dir string, login hostLogin, st *sharingHost, owner accountOwner, persist func() error) (*oauth2.Token, error) {
	ctx = oidc.ClientContext(ctx, accountIdentityClient())
	if !trustedEndpoint(login.Issuer) || !trustedEndpoint(login.Manager) || login.Host == nil || login.Host.ClientID == "" || len(login.Host.Scopes) == 0 {
		return nil, errors.New("invalid Dim account registration")
	}
	provider, err := oidc.NewProvider(ctx, login.Issuer)
	if err != nil {
		return nil, identityError(err, "invalid Dim account service")
	}
	endpoint := provider.Endpoint()
	if !trustedEndpoint(endpoint.TokenURL) || !trustedEndpoint(provider.UserInfoEndpoint()) {
		return nil, errors.New("invalid Dim account endpoints")
	}
	var token *oauth2.Token
	old := st.Pending
	if old == nil && st.Token.RefreshToken != "" {
		old = &st.Token
	}
	if old != nil {
		endpoint.AuthStyle = oauth2.AuthStyleInParams
		cfg := oauth2.Config{ClientID: login.Host.ClientID, Endpoint: endpoint}
		token, err = cfg.TokenSource(ctx, old).Token()
		if err != nil {
			var rejected *oauth2.RetrieveError
			if errors.As(err, &rejected) && rejected.ErrorCode == "invalid_grant" {
				return nil, errHostConsent
			}
			return nil, identityError(err, "could not refresh account access")
		}
	} else {
		settings, err := readSettings(dir)
		if err != nil {
			return nil, err
		}
		verifier := oauth2.GenerateVerifier()
		grant, err := owner(ctx, dir, delegationRequest{login.Owner, oauth2.S256ChallengeFromVerifier(verifier), settings.Name})
		if err != nil {
			return nil, err
		}
		if grant.Owner != login.Owner || grant.DelegationCode == "" {
			return nil, errors.New("account authorization was declined")
		}
		form := url.Values{"client_id": {login.Host.ClientID}, "grant_type": {"urn:dimcode:params:oauth:grant-type:remote-delegation"}, "delegation_code": {grant.DelegationCode}, "code_verifier": {verifier}}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.TokenURL, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, errors.New("invalid authorization endpoint")
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		response, err := accountHTTPClient().Do(req)
		if err != nil {
			return nil, errors.New("account service is unavailable")
		}
		defer response.Body.Close()
		var body struct {
			Access  string `json:"access_token"`
			Refresh string `json:"refresh_token"`
			Kind    string `json:"token_type"`
			Expires int    `json:"expires_in"`
			Scope   string `json:"scope"`
		}
		if response.StatusCode != 200 || json.NewDecoder(io.LimitReader(response.Body, 65536)).Decode(&body) != nil || body.Expires <= 0 {
			return nil, errors.New("account service rejected remote authorization")
		}
		if body.Scope != "" {
			for _, scope := range login.Host.Scopes {
				if !slices.Contains(strings.Fields(body.Scope), scope) {
					return nil, errHostConsent
				}
			}
		}
		token = &oauth2.Token{TokenType: body.Kind, AccessToken: body.Access, RefreshToken: body.Refresh, Expiry: time.Now().Add(time.Duration(body.Expires) * time.Second)}
	}
	if !token.Valid() || token.Expiry.IsZero() || token.RefreshToken == "" || !strings.EqualFold(token.TokenType, "bearer") {
		return nil, errors.New("invalid account grant")
	}
	if old != nil && token != st.Pending {
		st.Pending = token
		if err = persist(); err != nil {
			return nil, err
		}
	}
	who, err := provider.UserInfo(ctx, oauth2.StaticTokenSource(token))
	if err != nil {
		if temporaryAccountError(err) {
			return nil, errAccountUnavailable
		}
		return nil, errHostConsent
	}
	if who.Subject != login.Subject {
		return nil, errHostConsent
	}
	return token, nil
}

var errHostConsent = errors.New("authorize remote access again")

func hostSession(ctx context.Context, dir string, args []string, credential *accountOperation, deliver func(rcp.Credentials) error, owner accountOwner) (hostView, error) {
	var view hostView
	if len(args) == 0 {
		return view, errors.New("missing account operation")
	}
	action := args[0]
	switch action {
	case "host-credential":
		if credential == nil {
			return view, errors.New("missing connection ticket")
		}
	case "host-receiver":
		if credential == nil || credential.Ticket == nil || len(args) != 2 {
			return view, errors.New("missing owner or connection ticket")
		}
	case "status", "control":
		if len(args) != 1 {
			return view, errors.New("invalid status request")
		}
	case "mobile-enable":
		if len(args) < 2 || len(args) > 4 {
			return view, errors.New("invalid mobile account selection")
		}
		for i, policy := range args[2:] {
			if !knownIOSPolicy(policy) || slices.Contains(args[2:2+i], policy) {
				return view, errors.New("invalid mobile iOS policy selection")
			}
		}
	case "enable", "authorize", "disable", "devices", "invite", "mobile-disable":
		if len(args) != 2 {
			return view, errors.New("missing account selection")
		}
	case "revoke":
		if len(args) != 4 {
			return view, errors.New("missing device selection")
		}
	default:
		return view, errors.New("unknown account operation")
	}
	lock := flock.New(filepath.Join(dir, "rcp-host.lock"))
	ok, err := lock.TryLockContext(ctx, 50*time.Millisecond)
	if err != nil {
		return view, err
	}
	if !ok {
		return view, errors.New("account sharing is busy")
	}
	defer lock.Unlock()
	login, err := owner(ctx, dir, delegationRequest{})
	if err != nil {
		return view, err
	}
	view = hostView{Available: login.Available, Owner: login.Owner, Account: login.Display, iosEligibilityAvailable: login.IOSEligibilityAvailable}
	if !login.Available && action == "status" {
		return view, nil
	}
	file := filepath.Join(dir, "rcp-host.json")
	var st sharingHost
	err = load(file, &st)
	if err == nil {
		if st.Version != 1 {
			return view, errors.New("unsupported account sharing format")
		}
		if login.Owner != st.Owner || login.Issuer != st.Issuer || login.Subject != st.Subject || login.Host == nil || login.Manager != st.Manager || login.Host.ClientID != st.ClientID || !slices.Equal(login.Host.Scopes, st.Scopes) {
			if err = os.Remove(file); err != nil {
				return view, err
			}
			st = sharingHost{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return view, err
	}
	view.Enabled, view.Authorized = st.Enabled, st.ComputerID != "" && st.Token.RefreshToken != ""
	view.MobileEnabled = st.MobileEnabled
	if action == "status" || action == "control" && !view.Enabled {
		return view, nil
	}
	if login.Owner == "" || credential == nil && action != "control" && args[1] != login.Owner || login.Host == nil {
		if credential == nil {
			view.Changed = true
			return view, nil
		}
		return view, errors.New("the signed-in Dim account changed")
	}
	save := func() error { return writeJSON(file, st, replaceDurably) }
	if action == "disable" {
		st.Enabled = false
		view.Enabled = false
		if view.Authorized {
			return view, save()
		}
		return view, nil
	}
	if !view.Authorized && action != "authorize" {
		if credential == nil {
			view.Changed = true
			return view, nil
		}
		return view, errHostConsent
	}
	if credential != nil && (!st.Enabled || credential.ComputerID != st.ComputerID) {
		return view, errors.New("account sharing is disabled or the computer changed")
	}
	if action == "host-receiver" && args[1] != login.Owner {
		return view, errors.New("the signed-in Dim account changed")
	}
	if action == "invite" && !st.Enabled {
		view.Changed = true
		return view, nil
	}
	checkOwner := func() error {
		current, err := owner(ctx, dir, delegationRequest{})
		if err != nil {
			return err
		}
		if current.Owner != login.Owner {
			return errors.New("the signed-in Dim account changed")
		}
		return nil
	}
	var revokeOperationID string
	if action == "revoke" {
		revokeOperationID = rand.Text()
	}
	for attempt := 0; ; attempt++ {
		if st.Pending != nil || !st.Token.Valid() {
			token, err := hostToken(ctx, dir, login, &st, owner, save)
			if err != nil {
				if errors.Is(err, errHostConsent) && st.Token.RefreshToken != "" {
					if removeErr := os.Remove(file); removeErr != nil {
						return view, removeErr
					}
					if credential == nil {
						view.Changed = true
						view.Authorized = false
						view.Enabled = false
						return view, nil
					}
				}
				return view, err
			}
			st.Version, st.Owner, st.Issuer, st.Subject, st.Manager, st.ClientID = 1, login.Owner, login.Issuer, login.Subject, login.Manager, login.Host.ClientID
			st.Scopes = login.Host.Scopes
			st.Token, st.Pending = *token, nil
			if err = save(); err != nil {
				return view, err
			}
		}
		if err := checkOwner(); err != nil {
			return hostView{}, err
		}
		op := accountOperation{Action: action, Manager: st.Manager, ComputerID: st.ComputerID, AccessToken: st.Token.AccessToken}
		result := view
		if action == "control" {
			result.grants, err = op.authorizedClients(ctx)
			if err == nil {
				err = checkOwner()
			}
			if err == nil {
				result.control = &st
			}
		} else if action == "host-receiver" {
			key, keyErr := deviceExchangeKey(dir)
			if keyErr != nil {
				return result, keyErr
			}
			op.AuthorizedClientID, op.Generation = credential.AuthorizedClientID, credential.Generation
			op.Admitted = credential.Admitted
			result.receiver, err = op.hostReceiver(ctx, key, *credential.Ticket)
			if err == nil && result.receiver == accountReceiverMobile && !st.MobileEnabled {
				err = errors.New("mobile account receiver is disabled")
			}
			if policy := credential.Ticket.ClientPolicy; err == nil && policy != nil &&
				(!login.IOSEligibilityAvailable || !slices.Contains(st.MobileIOSPolicies, policy.Name) ||
					policy.Issuer != login.Issuer || policy.Subject != login.Subject) {
				err = errIOSMobilePolicy
			}
			if err == nil {
				err = checkOwner()
			}
		} else if credential != nil {
			op.AuthorizedClientID, op.Generation, op.Ticket = credential.AuthorizedClientID, credential.Generation, credential.Ticket
			grant, issueErr := accountCredential(ctx, dir, op)
			if issueErr == nil {
				if err := checkOwner(); err != nil {
					return hostView{}, err
				}
				if deliver != nil {
					return view, deliver(grant)
				}
				return view, nil
			}
			err = issueErr
		} else {
			result, err = st.apply(ctx, dir, args, view, op, revokeOperationID, checkOwner)
			if err == nil {
				if err := checkOwner(); err != nil {
					return hostView{}, err
				}
			}
		}
		var refused managerRefusal
		if attempt > 0 || !errors.As(err, &refused) || refused.status != http.StatusUnauthorized {
			return result, err
		}
		st.Token.Expiry = time.Now().Add(-time.Minute)
	}
}

func (st *sharingHost) apply(ctx context.Context, dir string, args []string, view hostView, op accountOperation, revokeOperationID string, checkOwner func() error) (hostView, error) {
	action := op.Action
	if action == "mobile-enable" || action == "mobile-disable" {
		if action == "mobile-enable" && !st.Enabled {
			return view, errors.New("enable account sharing before enabling mobile sharing")
		}
		if len(args) > 2 && !view.iosEligibilityAvailable {
			return view, errIOSMobilePolicy
		}
		if err := checkOwner(); err != nil {
			return hostView{}, err
		}
		st.MobileEnabled = action == "mobile-enable"
		st.MobileIOSPolicies = append([]string(nil), args[2:]...)
		sort.Strings(st.MobileIOSPolicies)
		view.MobileEnabled = st.MobileEnabled
		return view, writeJSON(filepath.Join(dir, "rcp-host.json"), st, replaceDurably)
	}
	if action == "authorize" || action == "enable" {
		if st.ComputerID == "" {
			registered, err := op.register(ctx, dir)
			if err != nil {
				return view, err
			}
			st.ComputerID = registered.ID
		}
		st.Enabled = true
		view.Enabled = true
		view.Authorized = true
		return view, writeJSON(filepath.Join(dir, "rcp-host.json"), st, replaceDurably)
	}
	clients, err := op.authorizedClients(ctx)
	if err != nil {
		return view, err
	}
	if action == "revoke" {
		idx := slices.IndexFunc(clients, func(d accountDevice) bool { return d.ID == args[2] && d.Generation == args[3] })
		if idx < 0 {
			return view, errors.New("this device authorization changed")
		}
		if err = checkOwner(); err != nil {
			return hostView{}, err
		}
		if err = op.revoke(ctx, clients[idx], revokeOperationID); err != nil {
			return view, err
		}
		clients = slices.Delete(clients, idx, idx+1)
		if err = os.WriteFile(filepath.Join(dir, revokedNotice(st.Owner, st.ComputerID, args[2], args[3])), nil, 0600); err != nil {
			return view, err
		}
	}
	sort.Slice(clients, func(i, j int) bool { return clients[i].ID < clients[j].ID })
	names := make([]device, len(clients))
	for i, d := range clients {
		names[i].Name = d.ClientDeviceName
	}
	labelDevices(names)
	for i, d := range clients {
		view.Devices = append(view.Devices, authorizedDevice{d.ID, names[i].Label, d.Generation})
	}
	sort.Slice(view.Devices, func(i, j int) bool { return view.Devices[i].Label < view.Devices[j].Label })
	if action == "invite" {
		if err = checkOwner(); err != nil {
			return hostView{}, err
		}
		invite, err := op.invite(ctx)
		if err != nil {
			return view, err
		}
		view.Invitation = &invite
	}
	return view, nil
}
