package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"sync"
	"time"
)

const mobileBackendVersion = 4

type mobileBackend struct {
	conn   io.ReadWriteCloser
	frames *bufio.Scanner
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
			Version    int    `json:"protocolVersion"`
			InstanceID string `json:"instanceId"`
		} `json:"result"`
	}
	if err := json.Unmarshal(reader.Bytes(), &reply); err != nil || reply.Version != "2.0" || reply.ID != hello.ID || len(reply.Error) != 0 || reply.Result.Version != mobileBackendVersion || reply.Result.InstanceID == "" {
		return nil, errors.New("backend did not confirm an App Server v4 connection")
	}
	if !stop() {
		return nil, ctx.Err()
	}
	ready = true
	return &mobileBackend{conn: conn, frames: reader}, nil
}
