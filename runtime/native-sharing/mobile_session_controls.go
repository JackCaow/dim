package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf16"
)

const (
	mobileCancelCapability = "session_cancel_v1"
	mobileSteerCapability  = "session_steer_v1"
	mobileNativeStop       = "session.stop"
)

var (
	errMobileControlTarget = errors.New("Open the original conversation before using this control.")
	errMobileControlDenied = errors.New("This connection is no longer authorized to control the conversation.")
	errMobileStopUncertain = errors.New("The stop result is unknown. Check whether the conversation is still running.")
	errMobileSteerUnknown  = errors.New("The input result is unknown. Check the conversation before retrying the same input.")
	errMobileSteerRejected = errors.New("The input was not saved. Refresh the conversation and try again.")
	errMobileSteerConflict = errors.New("This input identifier belongs to a different operation.")
	errMobileSteerFiles    = errors.New("Attachments are unavailable for this operation.")
)

func (b *mobileBusiness) hasControlTarget(target v4MobileTarget) bool {
	return target.SessionID != "" && target.BranchID != "" && b.active != nil && b.active.v4MobileTarget == target
}

func (b *mobileBusiness) cancelSession(ctx context.Context, raw json.RawMessage) (any, error) {
	var target v4MobileTarget
	if readMobileParams(raw, &target) != nil {
		return nil, errMobileDirectoryParams
	}
	if !b.hasControlTarget(target) {
		return nil, errMobileControlTarget
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, errMobileControlDenied
	}
	var stopped struct {
		Sequence *uint64 `json:"sequence"`
	}
	if err := b.call(ctx, mobileNativeStop, target, &stopped); err != nil || stopped.Sequence == nil {
		return nil, errMobileStopUncertain
	}
	return struct {
		OK bool `json:"ok"`
	}{true}, nil
}

func validMobileSteerID(id string) bool {
	return id != "" && strings.TrimSpace(id) == id && len(utf16.Encode([]rune(id))) <= 128
}

func (b *mobileBusiness) steerSession(ctx context.Context, raw json.RawMessage) (any, error) {
	var params struct {
		v4MobileTarget
		ID          string                  `json:"clientMessageId"`
		Message     *string                 `json:"message"`
		Attachments []mobileInputAttachment `json:"attachments"`
	}
	if decodeMobileInput(raw, &params) != nil || params.Message == nil {
		return nil, errMobileInputParams
	}
	if len(params.Attachments) != 0 {
		return nil, errMobileSteerFiles
	}
	if strings.TrimSpace(*params.Message) == "" {
		return nil, errMobileInputParams
	}
	if !b.hasControlTarget(params.v4MobileTarget) {
		return nil, errMobileControlTarget
	}
	target := mobileInputTarget{SessionID: params.SessionID, BranchID: params.BranchID}
	reply, err := b.submitPhoneInput(ctx, params.ID, target, *params.Message, nil, true)
	if err != nil {
		return nil, err
	}
	switch reply.State {
	case "accepted":
		return struct {
			Accepted bool `json:"accepted"`
		}{true}, nil
	case "notWritten":
		if reply.Reason == "authorization_changed" {
			return nil, errMobileControlDenied
		}
		return nil, errMobileSteerRejected
	case "conflict":
		return nil, errMobileSteerConflict
	default:
		return nil, errMobileSteerUnknown
	}
}
