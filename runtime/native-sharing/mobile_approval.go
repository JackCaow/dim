package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
)

const mobileApprovalCapability = "approval_withdraw_v1"

var (
	errMobileApprovalParams  = errors.New("Choose Allow once or Deny for the current approval request.")
	errMobileApprovalMissing = errors.New("This approval request is no longer available on this connection.")
	errMobileApprovalUnknown = errors.New("The approval result could not be confirmed. Check the current request.")
)

type v4MobileApprovalRef struct {
	v4MobileTarget
	RequestID string `json:"requestId"`
}

type v4MobileApprovalNotice struct {
	v4MobileApprovalRef
	method   string
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
	Call     struct {
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	} `json:"call"`
}

type mobileApprovalRef struct {
	SessionID string `json:"sessionId"`
	RequestID string `json:"requestId"`
}

type mobileApprovalOption struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}

func (active *mobileSubscription) projectApproval(notice v4MobileApprovalNotice, send func(mobileNotification) error) error {
	id := mobileMessageID(notice.v4MobileTarget, "approval", notice.RequestID)
	ref := mobileApprovalRef{notice.SessionID, id}
	_, pending := active.approvals[id]
	switch notice.method {
	case "approval.request":
		if pending {
			return nil
		}
		var input bytes.Buffer
		if notice.Call.Name == "" || len(notice.Call.Input) == 0 || notice.Call.Input[0] != '{' ||
			json.Compact(&input, notice.Call.Input) != nil || len(active.approvals) >= mobileNoticeLimit {
			return errMobileHistoryIncomplete
		}
		if active.approvals == nil {
			active.approvals = make(map[string]v4MobileApprovalRef)
		}
		active.approvals[id] = notice.v4MobileApprovalRef
		return send(mobileNotification{"2.0", "event/permission:requested", struct {
			mobileApprovalRef
			ToolName  string                 `json:"toolName"`
			ToolInput string                 `json:"toolInput"`
			Reason    string                 `json:"reason"`
			Options   []mobileApprovalOption `json:"options"`
		}{ref, notice.Call.Name, input.String(), notice.Reason, []mobileApprovalOption{{"allow", "allow_once"}, {"deny", "reject_once"}}}})
	case "approval.cancelled", "approval.resolved":
		if !pending {
			return nil
		}
		delete(active.approvals, id)
		if notice.method == "approval.cancelled" {
			return send(mobileNotification{"2.0", "event/permission:withdrawn", ref})
		}
		if notice.Decision != "allow" && notice.Decision != "deny" {
			return errMobileHistoryIncomplete
		}
		return send(mobileNotification{"2.0", "event/permission:resolved", struct {
			mobileApprovalRef
			Decision string `json:"decision"`
		}{ref, notice.Decision}})
	}
	return nil
}

func (b *mobileBusiness) approve(ctx context.Context, raw json.RawMessage) (any, error) {
	var params struct {
		mobileApprovalRef
		Decision   string          `json:"decision"`
		Remember   json.RawMessage `json:"remember"`
		SelectedID json.RawMessage `json:"selectedId"`
	}
	if readMobileParams(raw, &params) != nil || params.SessionID == "" || params.RequestID == "" ||
		(params.Decision != "allow" && params.Decision != "deny") ||
		(len(params.Remember) != 0 && string(params.Remember) != "false") {
		return nil, errMobileApprovalParams
	}
	if len(params.SelectedID) != 0 {
		var selected string
		if json.Unmarshal(params.SelectedID, &selected) != nil || selected != params.Decision {
			return nil, errMobileApprovalParams
		}
	}
	if b.active == nil || b.active.SessionID != params.SessionID {
		return nil, errMobileApprovalMissing
	}
	target, pending := b.active.approvals[params.RequestID]
	if !pending {
		return nil, errMobileApprovalMissing
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, errMobileControlDenied
	}
	native := struct {
		v4MobileApprovalRef
		Decision string `json:"decision"`
	}{target, params.Decision}
	if err := b.call(ctx, "approval.respond", native, &struct{}{}); err != nil {
		if errors.Is(err, errMobileBackendInvalidParams) {
			return nil, errMobileApprovalMissing
		}
		return nil, errMobileApprovalUnknown
	}
	return struct {
		OK bool `json:"ok"`
	}{true}, nil
}
