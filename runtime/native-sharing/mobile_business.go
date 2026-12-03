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
const mobilePolicyRefresh = 15 * time.Second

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
	reader         <-chan mobileBackendMessage
	writer         *json.Encoder
	closer         io.Closer
	requestID      uint64
	directory      mobileDirectory
	mobileRead     bool
	modelQuery     bool
	features       mobileCapabilities
	input          *mobileInputStore
	attachments    *mobileAttachmentStore
	fileImport     mobileFileImport
	inputAuthorize func(context.Context) error
	historyTokens  *mobileHistoryTokens
	eligibility    *accountIOSEligibility
	endpointID     string
	active         *mobileSubscription
	attaching      string
	notices        []v4MobileNotice
	noticeBytes    int
	noticeErr      error
}

var (
	errMobileBackendRead          = errors.New("The session could not be read. Reconnect and try again.")
	errMobileBackendInvalidParams = errors.New("The session could not be read. Refresh and try again.")
	errMobileBackendRejected      = errors.New("The App Server rejected the read. Refresh and try again.")
)

type mobileBackendError struct {
	Code int `json:"code"`
	Data struct {
		Kind string `json:"appError"`
	} `json:"data"`
}

func (e *mobileBackendError) Error() string { return e.Unwrap().Error() }

func (e *mobileBackendError) Unwrap() error {
	if e.Code == -32602 {
		return errMobileBackendInvalidParams
	}
	return errMobileBackendRejected
}

func (r *mobileRelay) serveBusiness(ctx context.Context, backend *mobileBackend, serverFrames <-chan mobileBackendMessage, backendClosed <-chan struct{}, checkPolicy mobilePolicyCheck, eligibility accountIOSEligibility, input *mobileInputStore, features mobileCapabilities, fileImport mobileFileImport) error {
	if err := r.socket.SetReadDeadline(time.Now().Add(mobilePeerIdle)); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	phoneFrames := make(chan mobileSocketFrame, 16)
	go func() {
		defer close(phoneFrames)
		defer cancel()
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
				if frame.request.Method == "rcp.ping" {
					select {
					case <-backendClosed:
						return
					default:
					}
					reply := mobileResponse{Version: "2.0", ID: frame.request.ID, Result: mobileBusinessPing(backend.mobileRead, input != nil, checkPolicy != nil, features)}
					if err := r.write(reply, time.Time{}); err != nil {
						return
					}
					continue
				}
			}
			select {
			case phoneFrames <- frame:
			case <-ctx.Done():
				return
			default:
				return
			}
		}
	}()

	business := mobileBusiness{
		reader: serverFrames, writer: json.NewEncoder(backend.conn), closer: backend.conn, requestID: 1,
		mobileRead: backend.mobileRead, modelQuery: backend.modelQuery, endpointID: "native-" + r.ticket.ComputerID,
		input: input, inputAuthorize: r.inputAuthorize, features: features,
	}
	if features.attachments {
		business.attachments = &mobileAttachmentStore{dir: input.dir}
		business.fileImport = fileImport
	}
	if features.history {
		business.historyTokens = &r.historyTokens
	}
	business.directory.call = business.call
	business.directory.groupWorktrees = features.groupWorktrees
	business.directory.mergeCatalog = features.mergeCatalog
	var refresh <-chan time.Time
	var policyTimer *time.Timer
	if checkPolicy != nil {
		business.eligibility = &eligibility
		policyTimer = time.NewTimer(mobilePolicyRefresh)
		defer policyTimer.Stop()
		refresh = policyTimer.C
	}
	recheck := func() error {
		current, err := checkPolicy(ctx)
		if err != nil {
			return err
		}
		eligibility = current
		policyTimer.Reset(mobilePolicyRefresh)
		return nil
	}
	send := func(notice mobileNotification) error {
		select {
		case <-refresh:
			if err := recheck(); err != nil {
				return err
			}
		default:
		}
		return r.write(notice, time.Time{})
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-refresh:
			if err := recheck(); err != nil {
				return err
			}
		case serverFrame, open := <-serverFrames:
			if !open || serverFrame.ID != nil || serverFrame.Method == "" {
				return errMobileBackendRead
			}
			if err := business.bufferNotice(serverFrame); err != nil {
				return err
			}
			if err := business.flushNotices(send); err != nil {
				return err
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
			if checkPolicy != nil {
				if err := recheck(); err != nil {
					return err
				}
			}
			if err := r.write(business.respond(ctx, phoneFrame.request), time.Time{}); err != nil {
				return err
			}
			if err := business.flushNotices(send); err != nil {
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
				if err := b.bufferNotice(message); err != nil {
					b.noticeErr = err
					return err
				}
				continue
			}
			if message.ID == nil || *message.ID != id {
				return errMobileBackendRead
			}
			if len(message.Error) != 0 {
				var failure mobileBackendError
				if len(message.Result) != 0 || json.Unmarshal(message.Error, &failure) != nil || failure.Code == 0 {
					return errMobileBackendRead
				}
				return &failure
			}
			if len(message.Result) == 0 || string(message.Result) == "null" {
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
	case "workspace.list":
		reply.Result, err = b.directory.workspaceList(read, request.Params)
	case "session.list":
		reply.Result, err = b.directory.sessionList(read, request.Params)
	case "model.list":
		if !b.modelQuery {
			reply.Error = &mobileError{Code: -32601, Message: errMobileModelCatalog.Error()}
		} else {
			reply.Result, err = b.modelList(read, request.Params)
		}
	case "session.load", "session.messages.load_older":
		if !b.mobileRead {
			reply.Error = &mobileError{Code: -32601, Message: "Conversation reads are unavailable on this host."}
		} else if request.Method == "session.load" {
			reply.Result, err = b.load(read, request.Params)
		} else {
			reply.Result, err = b.loadOlder(read, request.Params)
		}
	case "session.send_input", "session.send_status":
		if b.input == nil {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		} else if request.Method == "session.send_input" {
			reply.Result, err = b.sendInput(read, request.Params)
		} else {
			reply.Result, err = b.sendStatus(read, request.Params)
		}
	case "attachment.upload":
		if b.attachments == nil {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		} else {
			reply.Result, err = b.attachmentUpload(read, request.Params)
		}
	case "session.history.sync":
		if b.historyTokens == nil {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		} else {
			reply.Result, err = b.historySync(read, request.Params)
		}
	case "session.cancel":
		if b.features.cancel {
			reply.Result, err = b.cancelSession(read, request.Params)
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "permission_response":
		if b.features.approvals {
			reply.Result, err = b.approve(read, request.Params)
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "ask_response", "ask_cancel":
		if b.features.questions {
			reply.Result, err = b.answerQuestion(read, request.Params, request.Method == "ask_cancel")
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "session.fork":
		if b.features.fork {
			reply.Result, reply.Error = b.forkSession(read, request.Params)
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "session.set_model":
		if b.features.modelSelect {
			reply.Result, err = b.setModel(read, request.Params)
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "session.context_usage":
		if b.features.contextUsage {
			reply.Result, err = b.contextUsage(read, request.Params)
		} else {
			reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
		}
	case "submit", "session.create_and_submit", "session.steer":
		if request.Method == "session.steer" && b.features.steer {
			reply.Result, err = b.steerSession(read, request.Params)
			break
		}
		reply.Error = &mobileError{Code: -32602, Message: "This host is available for read-only mobile access. The message was not sent."}
	default:
		reply.Error = &mobileError{Code: -32601, Message: "Method not found"}
	}
	if err != nil {
		reply.Result = nil
		if errors.Is(err, errMobileDirectoryParams) || errors.Is(err, errMobileInputParams) || errors.Is(err, errMobileControlTarget) ||
			errors.Is(err, errMobileApprovalParams) || errors.Is(err, errMobileQuestionParams) ||
			errors.Is(err, errMobileAttachmentParams) || errors.Is(err, errMobileAttachmentConflict) {
			reply.Error = &mobileError{Code: -32602, Message: err.Error()}
		} else {
			reply.Error = &mobileError{Code: -32000, Message: err.Error()}
			var expired mobileAttachmentExpired
			if errors.As(err, &expired) {
				reply.Error.Data = &mobileOperationErrorData{Kind: "attachment_staging_expired", NextOffset: &expired.NextOffset}
			} else if errors.Is(err, errMobileAttachmentPending) {
				reply.Error.Data = &mobileOperationErrorData{Kind: mobileAttachmentReason(err)}
			}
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

type mobileCapabilities struct {
	history        bool
	groupWorktrees bool
	mergeCatalog   bool
	cancel         bool
	steer          bool
	approvals      bool
	questions      bool
	fork           bool
	forkAnchor     bool
	modelSelect    bool
	contextUsage   bool
	attachments    bool
}

func (features mobileCapabilities) appendTo(capabilities []string) []string {
	if features.history {
		capabilities = append(capabilities, mobileHistoryResumeCapability)
	}
	if features.groupWorktrees {
		capabilities = append(capabilities, mobileWorktreeGroupCapability)
	}
	if features.mergeCatalog {
		capabilities = append(capabilities, mobileCatalogMergeCapability)
	}
	if features.cancel {
		capabilities = append(capabilities, mobileCancelCapability)
	}
	if features.steer {
		capabilities = append(capabilities, mobileSteerCapability)
	}
	if features.approvals {
		capabilities = append(capabilities, mobileApprovalCapability)
	}
	if features.questions {
		capabilities = append(capabilities, mobileQuestionCapability)
	}
	if features.fork {
		capabilities = append(capabilities, mobileForkCapability)
	}
	if features.forkAnchor {
		capabilities = append(capabilities, mobileForkAnchorCapability)
	}
	if features.modelSelect {
		capabilities = append(capabilities, mobileModelSelectCapability)
	}
	if features.contextUsage {
		capabilities = append(capabilities, mobileContextUsageCapability)
	}
	if features.attachments {
		capabilities = append(capabilities, mobileAttachmentCapability)
	}
	return capabilities
}

func mobileBusinessPing(read, input, restricted bool, features mobileCapabilities) mobilePing {
	capabilities := []string{"dim.app-server.v4"}
	if read {
		capabilities = append(capabilities,
			"workspace_catalog_v1", "workspace_catalog_page_v1",
			"workspace_terminal_sessions_v1", "session_catalog_page_v1",
			"session_load_summary_v1",
		)
	}
	if input {
		capabilities = append(capabilities, mobileInputCapability)
		if restricted {
			capabilities = append(capabilities, mobileIOSExecutionCapability)
		}
	}
	return mobilePing{true, time.Now().UnixMilli(), mobileRCPVersion, features.appendTo(capabilities)}
}
