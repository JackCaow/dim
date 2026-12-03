package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	mobileFrameLimit     = 1 << 20
	mobileWriteWait      = 3 * time.Second
	mobileRelayKeepalive = 30 * time.Second
	mobilePeerIdle       = 60 * time.Second
	mobileRCPVersion     = 2
)

type mobileRelay struct {
	ticket             accountTicket
	socket             *websocket.Conn
	key                cipher.AEAD
	attached           atomic.Bool
	writeMu            sync.Mutex
	input              *mobileInputStore
	inputAuthorize     func(context.Context) error
	paired             bool
	pairedInput        bool
	historyTokens      mobileHistoryTokens
	pairedCapabilities mobileCapabilities
}

// The relay dial precedes Manager readiness. Mounting the relay does not attach a business connection.
func mountMobileRelay(ctx context.Context, ticket accountTicket, key *ecdh.PrivateKey) (*mobileRelay, error) {
	if key == nil || !validSegment(ticket.ID) || ticket.AccountID == "" || ticket.ComputerID == "" || ticket.AuthorizedClientID == "" || ticket.Generation == "" || ticket.ClientDeviceID == "" || !time.Now().Before(ticket.ExpiresAt) {
		return nil, errors.New("invalid mobile connection ticket")
	}
	if !bytes.Equal(ticket.HostKey, key.PublicKey().Bytes()) {
		return nil, errors.New("ticket belongs to another computer")
	}
	secret, err := accountTicketSecret(key, ticket.ClientKey)
	if err != nil {
		return nil, err
	}
	material, err := hkdf.Key(sha256.New, secret, []byte(ticket.ID), "dim-rcp-v1", 32)
	clear(secret)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(material)
	clear(material)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	address, err := ticket.relayAddress("daemon")
	if err != nil {
		return nil, err
	}
	startup, cancel := context.WithDeadline(ctx, ticket.ExpiresAt)
	defer cancel()
	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	socket, response, err := dialer.DialContext(startup, address, nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		return nil, errors.New("mobile account relay unavailable")
	}
	socket.SetReadLimit(mobileFrameLimit)
	privateKey := key.Bytes()
	historyTokens := newMobileHistoryTokens(privateKey, ticket)
	clear(privateKey)
	return &mobileRelay{ticket: ticket, socket: socket, key: aead, historyTokens: historyTokens}, nil
}

type mobileRequest struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mobileResponse struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *mobileError    `json:"error,omitempty"`
}

type mobileError struct {
	Code    int                       `json:"code"`
	Message string                    `json:"message"`
	Data    *mobileOperationErrorData `json:"data,omitempty"`
}

type mobileOperationErrorData struct {
	Kind       string `json:"kind"`
	SessionID  string `json:"sessionId,omitempty"`
	NextOffset *int64 `json:"nextOffset,omitempty"`
}

func parseMobileRequest(data []byte) (mobileRequest, error) {
	var request mobileRequest
	if err := json.Unmarshal(data, &request); err != nil || request.Version != "2.0" || len(request.ID) == 0 || request.Method == "" {
		return mobileRequest{}, errors.New("invalid mobile RPC request")
	}
	// Request IDs may be strings or JSON numbers. Unmarshal above already validated their syntax.
	first := request.ID[0]
	if first != '"' && first != '-' && (first < '0' || first > '9') {
		return mobileRequest{}, errors.New("invalid mobile RPC request ID")
	}
	return request, nil
}

func (r *mobileRelay) pair(data []byte) error {
	request, err := parseMobileRequest(data)
	if err != nil || request.Method != "rcp.pair" {
		return errors.New("expected a mobile RCP pairing request")
	}
	var params struct {
		PublicKey    string   `json:"publicKey"`
		Capabilities []string `json:"capabilities"`
	}
	if json.Unmarshal(request.Params, &params) != nil {
		return errors.New("invalid mobile RCP pairing request")
	}
	public, err := base64.StdEncoding.DecodeString(params.PublicKey)
	if err != nil || subtle.ConstantTimeCompare(public, r.ticket.ClientKey) != 1 {
		return errors.New("mobile pairing key does not match the ticket")
	}
	if r.attached.Load() {
		return nil
	}
	if !r.paired {
		r.paired = true
		r.pairedInput = r.input != nil && slices.Contains(params.Capabilities, mobileInputCapability) &&
			(r.ticket.ClientPolicy == nil || slices.Contains(params.Capabilities, mobileIOSExecutionCapability))
		controls := r.pairedInput && r.inputAuthorize != nil
		fork := controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileForkCapability)
		r.pairedCapabilities = mobileCapabilities{
			history:        r.inputAuthorize != nil && slices.Contains(params.Capabilities, mobileHistoryResumeCapability),
			groupWorktrees: slices.Contains(params.Capabilities, mobileWorktreeGroupCapability),
			mergeCatalog:   slices.Contains(params.Capabilities, mobileCatalogMergeCapability),
			cancel:         controls && slices.Contains(params.Capabilities, mobileCancelCapability),
			steer:          controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileSteerCapability),
			approvals:      controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileApprovalCapability),
			questions:      controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileQuestionCapability),
			fork:           fork,
			forkAnchor:     fork && slices.Contains(params.Capabilities, mobileForkAnchorCapability),
			modelSelect:    controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileModelSelectCapability),
			contextUsage:   r.inputAuthorize != nil && slices.Contains(params.Capabilities, mobileContextUsageCapability),
			attachments:    controls && r.ticket.ClientPolicy == nil && slices.Contains(params.Capabilities, mobileAttachmentCapability),
		}
	}
	result := struct {
		OK           bool     `json:"ok"`
		Capabilities []string `json:"capabilities,omitempty"`
	}{OK: true}
	if r.pairedInput {
		result.Capabilities = []string{mobileInputCapability}
		if r.ticket.ClientPolicy != nil {
			result.Capabilities = append(result.Capabilities, mobileIOSExecutionCapability)
		}
	}
	result.Capabilities = r.pairedCapabilities.appendTo(result.Capabilities)
	return r.write(mobileResponse{Version: "2.0", ID: request.ID, Result: result}, r.ticket.ExpiresAt)
}

// The backend connection stays live until the relay closes. It opens only after the ticket's
// peer proves key possession and the host rechecks the current grant.
func (r *mobileRelay) serve(ctx context.Context, authorize func(context.Context) error, checkPolicy mobilePolicyCheck, dialBackend func(context.Context) (io.ReadWriteCloser, error), confirm func(func() error) error) error {
	defer r.socket.Close()
	if (r.ticket.ClientPolicy != nil) != (checkPolicy != nil) {
		return errIOSMobilePolicy
	}
	stop := context.AfterFunc(ctx, func() { r.socket.Close() })
	defer stop()
	keepalive, endKeepalive := context.WithCancel(ctx)
	defer endKeepalive()
	go r.keepRelayAlive(keepalive)
	if err := r.socket.SetReadDeadline(r.ticket.ExpiresAt); err != nil {
		return err
	}
	kind, data, err := r.socket.ReadMessage()
	if err != nil {
		return err
	}
	if kind != websocket.TextMessage {
		return errors.New("expected a plaintext mobile pairing request")
	}
	if err := r.pair(data); err != nil {
		return err
	}
	for {
		kind, data, err := r.socket.ReadMessage()
		if err != nil {
			return err
		}
		if kind == websocket.TextMessage {
			if err := r.pair(data); err != nil {
				return err
			}
			continue
		}
		plaintext, err := r.decrypt(data)
		if err != nil {
			return err
		}
		request, err := parseMobileRequest(plaintext)
		if err != nil {
			return err
		}
		if request.Method != "rcp.ping" {
			return errors.New("expected an authenticated mobile ping before business requests")
		}
		admissionDeadline := time.Now().Add(accountCheckTimeout)
		if admissionDeadline.After(r.ticket.ExpiresAt) {
			admissionDeadline = r.ticket.ExpiresAt
		}
		attach, cancel := context.WithDeadline(ctx, admissionDeadline)
		err = attach.Err()
		if err == nil {
			err = authorize(attach)
		}
		var backend *mobileBackend
		if err == nil {
			backend, err = openMobileBackend(attach, dialBackend)
		}
		var backendFrames <-chan mobileBackendMessage
		var backendClosed <-chan struct{}
		if backend != nil {
			defer backend.conn.Close()
			backendFrames, backendClosed = backend.readFrames(ctx)
		}
		if err == nil {
			err = authorize(attach)
		}
		var eligibility accountIOSEligibility
		if err == nil && checkPolicy != nil {
			if !backend.mobileRead || !backend.modelQuery {
				err = errIOSMobilePolicy
			} else {
				eligibility, err = checkPolicy(attach)
			}
		}
		if err == nil {
			err = attach.Err()
		}
		cancel()
		if err != nil {
			return err
		}
		var input *mobileInputStore
		if r.pairedInput && backend.mobileInput && (checkPolicy == nil || backend.iosInput) {
			input = r.input
		}
		fork := r.pairedCapabilities.fork && input != nil && backend.mobileFork
		features := mobileCapabilities{
			history:        r.pairedCapabilities.history && backend.mobileHistoryForward,
			groupWorktrees: r.pairedCapabilities.groupWorktrees && backend.mobileWorktreeCatalog,
			mergeCatalog:   r.pairedCapabilities.mergeCatalog && backend.mobileRead,
			cancel:         r.pairedCapabilities.cancel && input != nil && backend.mobileStop,
			steer:          r.pairedCapabilities.steer && input != nil,
			approvals:      r.pairedCapabilities.approvals && input != nil && backend.mobileApprovals,
			questions:      r.pairedCapabilities.questions && input != nil && backend.mobileQuestions,
			fork:           fork,
			forkAnchor:     fork && r.pairedCapabilities.forkAnchor,
			modelSelect:    r.pairedCapabilities.modelSelect && input != nil && backend.mobileModelSelect,
			contextUsage:   r.pairedCapabilities.contextUsage && backend.mobileContextUsage,
			attachments:    r.pairedCapabilities.attachments && input != nil && backend.mobileUpload,
		}
		reply := mobileResponse{Version: "2.0", ID: request.ID, Result: mobileBusinessPing(backend.mobileRead, input != nil, checkPolicy != nil, features)}
		if err := confirm(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !time.Now().Before(admissionDeadline) {
				return context.DeadlineExceeded
			}
			select {
			case <-backendClosed:
				return errMobileBackendRead
			default:
			}
			if err := r.write(reply, admissionDeadline); err != nil {
				return err
			}
			select {
			case <-backendClosed:
				return errMobileBackendRead
			default:
			}
			r.attached.Store(true)
			return nil
		}); err != nil {
			return err
		}
		return r.serveBusiness(ctx, backend, backendFrames, backendClosed, checkPolicy, eligibility, input, features, backend.importFile(dialBackend))
	}
}

func (r *mobileRelay) keepRelayAlive(ctx context.Context) {
	tick := time.NewTicker(mobileRelayKeepalive)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := r.socket.WriteControl(websocket.PingMessage, nil, time.Now().Add(mobileWriteWait)); err != nil {
				r.socket.Close()
				return
			}
		}
	}
}

func (r *mobileRelay) decrypt(data []byte) ([]byte, error) {
	nonceEnd := 4 + r.key.NonceSize()
	if len(data) < nonceEnd+r.key.Overhead() || int(binary.BigEndian.Uint32(data)) != r.key.NonceSize() {
		return nil, errors.New("invalid mobile RCP encrypted frame")
	}
	return r.key.Open(nil, data[4:nonceEnd], data[nonceEnd:], nil)
}

func (r *mobileRelay) write(response any, limit time.Time) error {
	plaintext, err := json.Marshal(response)
	if err != nil {
		return err
	}
	frame := make([]byte, 4+r.key.NonceSize(), 4+r.key.NonceSize()+len(plaintext)+r.key.Overhead())
	binary.BigEndian.PutUint32(frame, uint32(r.key.NonceSize()))
	nonce := frame[4:]
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	frame = r.key.Seal(frame, nonce, plaintext, nil)
	deadline := time.Now().Add(mobileWriteWait)
	if !limit.IsZero() && limit.Before(deadline) {
		deadline = limit
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if err := r.socket.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return r.socket.WriteMessage(websocket.BinaryMessage, frame)
}
