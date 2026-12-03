package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"slices"
	"sync"
	"time"
)

const mobileBackendVersion = 4

type mobileBackend struct {
	conn                  io.ReadWriteCloser
	frames                *bufio.Scanner
	instanceID            string
	mobileUpload          bool
	mobileRead            bool
	modelQuery            bool
	mobileInput           bool
	mobileStop            bool
	mobileApprovals       bool
	mobileQuestions       bool
	mobileFork            bool
	mobileModelSelect     bool
	mobileContextUsage    bool
	iosInput              bool
	mobileHistoryForward  bool
	mobileWorktreeCatalog bool
}

type mobileBackendPipe struct {
	io.ReadCloser
	io.WriteCloser
	cmd    *exec.Cmd
	cancel context.CancelFunc
	once   sync.Once
}

func (p *mobileBackendPipe) Close() error {
	p.once.Do(func() {
		p.cancel()
		p.WriteCloser.Close()
		p.ReadCloser.Close()
		_ = p.cmd.Wait()
	})
	return nil
}

func mobileBackendDialer(lifetime context.Context, endpoint string) func(context.Context) (io.ReadWriteCloser, error) {
	return func(ctx context.Context) (io.ReadWriteCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		run, cancel := context.WithCancel(lifetime)
		cmd := exec.CommandContext(run, sibling("dim-terminal-transport"), "mobile-app-server", endpoint)
		input, err := cmd.StdinPipe()
		if err != nil {
			cancel()
			return nil, err
		}
		output, err := cmd.StdoutPipe()
		if err != nil {
			cancel()
			input.Close()
			return nil, err
		}
		cmd.Cancel = input.Close
		cmd.WaitDelay = time.Second
		if err := cmd.Start(); err != nil {
			cancel()
			input.Close()
			output.Close()
			return nil, err
		}
		return &mobileBackendPipe{ReadCloser: output, WriteCloser: input, cmd: cmd, cancel: cancel}, nil
	}
}

// openMobileBackend opens one local NDJSON connection for this authenticated RCP peer.
// Only a host-created hello is sent here. Mobile requests never enter the local connection.
func openMobileBackend(ctx context.Context, dial func(context.Context) (io.ReadWriteCloser, error)) (*mobileBackend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := dial(ctx)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	ready := false
	defer func() {
		stop()
		if !ready {
			conn.Close()
		}
	}()
	var hello struct {
		Version string `json:"jsonrpc"`
		ID      int    `json:"id"`
		Method  string `json:"method"`
		Params  struct {
			Version    int    `json:"protocolVersion"`
			ClientKind string `json:"clientKind"`
			ClientName string `json:"clientName"`
		} `json:"params"`
	}
	hello.Version, hello.ID, hello.Method = "2.0", 1, "hello"
	hello.Params.Version, hello.Params.ClientKind, hello.Params.ClientName = mobileBackendVersion, "other", "DimRemote"
	if err := json.NewEncoder(conn).Encode(hello); err != nil {
		return nil, err
	}
	reader := bufio.NewScanner(conn)
	reader.Buffer(make([]byte, 4<<10), mobileFrameLimit)
	if !reader.Scan() {
		return nil, errors.New("App Server hello did not reply")
	}
	var reply struct {
		Version string          `json:"jsonrpc"`
		ID      int             `json:"id"`
		Error   json.RawMessage `json:"error"`
		Result  struct {
			Version    int      `json:"protocolVersion"`
			InstanceID string   `json:"instanceId"`
			Features   []string `json:"features"`
		} `json:"result"`
	}
	if err := json.Unmarshal(reader.Bytes(), &reply); err != nil || reply.Version != "2.0" || reply.ID != hello.ID || len(reply.Error) != 0 || reply.Result.Version != mobileBackendVersion || reply.Result.InstanceID == "" {
		return nil, errors.New("backend did not confirm an App Server v4 connection")
	}
	if !stop() {
		return nil, ctx.Err()
	}
	ready = true
	canRead := mobileBackendCanRead(reply.Result.Features)
	canReadModel := canRead && slices.Contains(reply.Result.Features, mobileNativeModelGet)
	canQueryModels := slices.Contains(reply.Result.Features, mobileModelQuery)
	return &mobileBackend{
		conn: conn, frames: reader, instanceID: reply.Result.InstanceID,
		mobileUpload: slices.Contains(reply.Result.Features, mobileNativeUploadMethod),
		mobileRead:   canRead,
		modelQuery:   canQueryModels,
		mobileInput: canRead && slices.Contains(reply.Result.Features, "session.create") &&
			slices.Contains(reply.Result.Features, "session.submit") && slices.Contains(reply.Result.Features, "session.input_lookup"),
		mobileStop:           canRead && slices.Contains(reply.Result.Features, mobileNativeStop),
		mobileApprovals:      canRead && slices.Contains(reply.Result.Features, "session.attach.mobile.approvals"),
		mobileQuestions:      canRead && slices.Contains(reply.Result.Features, "session.attach.mobile.questions"),
		mobileFork:           canRead && slices.Contains(reply.Result.Features, "session.fork") && slices.Contains(reply.Result.Features, mobileForkResolve),
		mobileModelSelect:    canQueryModels && canReadModel && slices.Contains(reply.Result.Features, mobileNativeModelUpdate),
		mobileContextUsage:   canReadModel && slices.Contains(reply.Result.Features, "session.methods"),
		iosInput:             slices.Contains(reply.Result.Features, mobileIOSSubmitMethod),
		mobileHistoryForward: canRead && slices.Contains(reply.Result.Features, mobileHistoryForwardFeature),
		mobileWorktreeCatalog: canRead && slices.Contains(reply.Result.Features, mobileWorktreeListMethod) &&
			slices.Contains(reply.Result.Features, "session.catalog.workspaces"),
	}, nil
}

func mobileBackendCanRead(features []string) bool {
	for _, feature := range []string{
		"session.history.mobile", "session.catalog", "session.catalog.sessionIds",
		"session.workspace.summaries", "session.attach.expectedCwd",
	} {
		if !slices.Contains(features, feature) {
			return false
		}
	}
	return true
}

// readFrames starts before the candidate is published. EOF and invalid local
// frames are visible to admission even before the phone actor starts.
func (b *mobileBackend) readFrames(ctx context.Context) (<-chan mobileBackendMessage, <-chan struct{}) {
	frames := make(chan mobileBackendMessage, 1)
	closed := make(chan struct{})
	go func() {
		defer close(frames)
		defer close(closed)
		for b.frames.Scan() {
			var frame mobileBackendMessage
			if err := json.Unmarshal(b.frames.Bytes(), &frame); err != nil || frame.Version != "2.0" {
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	return frames, closed
}
