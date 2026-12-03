package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/gorilla/websocket"
)

const mobileBusinessWait = 12 * time.Second

type mobileBackendMessage struct {
	Version string          `json:"jsonrpc"`
	ID      *uint64         `json:"id,omitempty"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mobileBackendRequest struct {
	Version string `json:"jsonrpc"`
	ID      uint64 `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type mobileSocketFrame struct {
	pair    []byte
	request mobileRequest
}

type mobileBusiness struct {
	reader    <-chan mobileBackendMessage
	writer    *json.Encoder
	closer    io.Closer
	requestID uint64
	directory mobileDirectory
}

var errMobileBackendRead = errors.New("The session could not be read. Reconnect and try again.")

func (r *mobileRelay) serveBusiness(ctx context.Context, backend *mobileBackend) error {
	if err := r.socket.SetReadDeadline(time.Now().Add(mobilePeerIdle)); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	serverFrames := make(chan mobileBackendMessage)
	phoneFrames := make(chan mobileSocketFrame)
	go func() {
		defer close(serverFrames)
		for backend.frames.Scan() {
			var frame mobileBackendMessage
			if err := json.Unmarshal(backend.frames.Bytes(), &frame); err != nil || frame.Version != "2.0" {
				return
			}
			select {
			case serverFrames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		defer close(phoneFrames)
		for {
			kind, data, err := r.socket.ReadMessage()
			if err != nil {
				return
			}
			frame := mobileSocketFrame{}
			if kind == websocket.TextMessage {
				frame.pair = data
			} else {
				plain, err := r.decrypt(data)
				if err != nil {
					return
				}
				frame.request, err = parseMobileRequest(plain)
				if err != nil {
					return
				}
				if err := r.socket.SetReadDeadline(time.Now().Add(mobilePeerIdle)); err != nil {
					return
				}
			}
			select {
			case phoneFrames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()

	business := mobileBusiness{reader: serverFrames, writer: json.NewEncoder(backend.conn), closer: backend.conn, requestID: 1}
	business.directory.call = business.call
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case serverFrame, open := <-serverFrames:
			if !open || serverFrame.ID != nil || serverFrame.Method == "" {
				return errMobileBackendRead
			}
		case phoneFrame, open := <-phoneFrames:
			if !open {
				return io.EOF
			}
			if phoneFrame.pair != nil {
				if err := r.pair(phoneFrame.pair); err != nil {
					return err
				}
				continue
			}
			if err := r.write(business.respond(ctx, phoneFrame.request), time.Time{}); err != nil {
				return err
			}
		}
	}
}

func (b *mobileBusiness) call(ctx context.Context, method string, params, result any) error {
	b.requestID++
	id := b.requestID
	stop := context.AfterFunc(ctx, func() { _ = b.closer.Close() })
	defer stop()
	if err := b.writer.Encode(mobileBackendRequest{"2.0", id, method, params}); err != nil {
		return errMobileBackendRead
	}
	for {
		select {
		case <-ctx.Done():
			return errMobileBackendRead
		case message, open := <-b.reader:
			if !open {
				return errMobileBackendRead
			}
			if message.ID == nil && message.Method != "" {
				continue
			}
			if message.ID == nil || *message.ID != id || len(message.Error) != 0 || len(message.Result) == 0 || string(message.Result) == "null" {
				return errMobileBackendRead
			}
			if err := json.Unmarshal(message.Result, result); err != nil {
				return errMobileBackendRead
			}
			return nil
		}
	}
}

func (b *mobileBusiness) respond(ctx context.Context, request mobileRequest) mobileResponse {
	reply := mobileResponse{Version: "2.0", ID: request.ID}
	read, cancel := context.WithTimeout(ctx, mobileBusinessWait)
	defer cancel()
	var err error
	switch request.Method {
	case "rcp.ping":
		reply.Result = mobileBusinessPing()
	case "workspace.list":
		reply.Result, err = b.directory.workspaceList(read, request.Params)
	case "session.list":
		reply.Result, err = b.directory.sessionList(read, request.Params)
	case "submit", "session.create_and_submit", "session.steer":
		reply.Error = &mobileError{Code: -32602, Message: "This host is available for read-only mobile access. The message was not sent."}
	default:
		reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
	}
	if err != nil {
		reply.Result = nil
		if errors.Is(err, errMobileDirectoryParams) {
			reply.Error = &mobileError{Code: -32602, Message: errMobileDirectoryParams.Error()}
		} else {
			reply.Error = &mobileError{Code: -32000, Message: err.Error()}
		}
	}
	return reply
}

type mobilePing struct {
	OK              bool     `json:"ok"`
	HostTime        int64    `json:"hostTimeMs"`
	ProtocolVersion int      `json:"protocolVersion"`
	Capabilities    []string `json:"capabilities"`
}

func mobileBusinessPing() mobilePing {
	return mobilePing{true, time.Now().UnixMilli(), mobileRCPVersion, []string{"dim.app-server.v4"}}
}
