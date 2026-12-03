package main

import (
	"context"
	"encoding/json"
)

const (
	mobileForkCapability       = "session_fork_v1"
	mobileForkAnchorCapability = "session_fork_anchor_v1"
	mobileForkResolve          = "session.fork.resolve"
)

type mobileForkErrorData struct {
	Kind      string `json:"kind"`
	SessionID string `json:"sessionId,omitempty"`
}

type v4MobileForkAnchor struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

func (b *mobileBusiness) forkSession(ctx context.Context, raw json.RawMessage) (any, *mobileError) {
	var params struct {
		SessionID string          `json:"sessionId"`
		MessageID json.RawMessage `json:"messageId"`
	}
	invalidTarget := &mobileError{Code: -32602, Message: "Open the original conversation on its root branch before copying it."}
	if readMobileParams(raw, &params) != nil || params.SessionID == "" || b.active == nil ||
		b.active.SessionID != params.SessionID || b.active.BranchID != "main" || b.active.cwd == "" {
		return nil, invalidTarget
	}
	source := b.active
	var anchor *v4MobileForkAnchor
	if len(params.MessageID) != 0 {
		var messageID string
		var identity []string
		if !b.features.forkAnchor || json.Unmarshal(params.MessageID, &messageID) != nil || json.Unmarshal([]byte(messageID), &identity) != nil ||
			len(identity) != 4 || identity[3] == "" || messageID != mobileMessageID(source.v4MobileTarget, identity[2], identity[3]) {
			return nil, &mobileError{Code: -32602, Message: "This message cannot be used as a copy point for the current conversation."}
		}
		switch identity[2] {
		case "user", "assistant", "result":
			anchor = &v4MobileForkAnchor{Kind: identity[2], ID: identity[3]}
		default:
			return nil, &mobileError{Code: -32602, Message: "This type of message cannot be used as a copy point."}
		}
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, &mobileError{Code: -32000, Message: errMobileControlDenied.Error()}
	}
	var point struct {
		At *uint64 `json:"at"`
	}
	resolve := struct {
		v4MobileTarget
		Anchor *v4MobileForkAnchor `json:"anchor,omitempty"`
	}{source.v4MobileTarget, anchor}
	if err := b.call(ctx, mobileForkResolve, resolve, &point); err != nil || point.At == nil || *point.At > 9007199254740991 {
		return nil, &mobileError{Code: -32000, Message: "The copy point could not be confirmed. Refresh the conversation and try an available point."}
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, &mobileError{Code: -32000, Message: errMobileControlDenied.Error()}
	}
	var forked struct {
		SessionID string  `json:"sessionId"`
		Sequence  *uint64 `json:"sequence"`
	}
	request := struct {
		SessionID string `json:"sessionId"`
		At        uint64 `json:"at"`
	}{params.SessionID, *point.At}
	if err := b.call(ctx, "session.fork", request, &forked); err != nil || forked.SessionID == "" || forked.SessionID == source.SessionID || forked.Sequence == nil || *forked.Sequence < *point.At {
		return nil, &mobileError{
			Code: -32000, Message: "The copy could not be confirmed. Check the conversation list before trying again.",
			Data: &mobileForkErrorData{Kind: "fork_unknown"},
		}
	}
	created := &mobileError{
		Code: -32000, Message: "The copy was created. Refresh the conversation list to find it.",
		Data: &mobileForkErrorData{Kind: "fork_created", SessionID: forked.SessionID},
	}
	page, err := b.directory.sessions(ctx, v4CatalogParams{
		mobileCatalogWindow: mobileCatalogWindow{Limit: 1}, SessionIDs: []string{forked.SessionID},
		WithACPSessions: true, WithAutomation: true,
	})
	if err != nil || len(page.Sessions) != 1 || page.NextCursor != "" || page.Sessions[0].ID != forked.SessionID || page.Sessions[0].Cwd != source.cwd {
		return nil, created
	}
	worktrees, err := b.directory.worktreeView(ctx)
	if err != nil {
		return nil, created
	}
	row, err := page.Sessions[0].mobile(worktrees)
	if err != nil {
		return nil, created
	}
	return struct {
		Session mobileSessionItem `json:"session"`
	}{row}, nil
}
