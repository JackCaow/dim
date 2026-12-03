package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strconv"
	"strings"
)

const (
	mobileModelSelectCapability  = "session_set_model_v1"
	mobileContextUsageCapability = "context_usage_v1"
	mobileNativeModelGet         = "session.model.get"
	mobileNativeModelUpdate      = "session.model.update"
	mobileNativeContextUsage     = "session.context.usage"
)

var (
	errMobileModelChanged  = errors.New("The selected model changed. Refresh the conversation before choosing again.")
	errMobileModelRejected = errors.New("The model selection was rejected. Check the available models.")
	errMobileModelUnknown  = errors.New("The model selection could not be confirmed. Refresh the conversation before choosing again.")
	errMobileUsageRead     = errors.New("Conversation context usage could not be read.")
)

type v4MobileModelRead struct {
	v4MobileTarget
	Through *uint64 `json:"through,omitempty"`
}

type v4MobileModelState struct {
	BranchID      string  `json:"branchId"`
	Through       *uint64 `json:"through"`
	Configuration *struct {
		Model             mobileModelTarget `json:"model"`
		CatalogProviderID string            `json:"catalogProviderId"`
	} `json:"configuration"`
}

func (state v4MobileModelState) modelFor(read v4MobileModelRead) mobileModelTarget {
	if state.BranchID != read.BranchID || state.Through == nil ||
		read.Through != nil && *state.Through != *read.Through || state.Configuration == nil {
		return mobileModelTarget{}
	}
	target := state.Configuration.Model
	if state.Configuration.CatalogProviderID != "" {
		target.ProviderID = state.Configuration.CatalogProviderID
	}
	return target
}

func (b *mobileBusiness) setModel(ctx context.Context, raw json.RawMessage) (any, error) {
	var params struct {
		v4MobileTarget
		mobileModelTarget
	}
	if readMobileParams(raw, &params) != nil || strings.TrimSpace(params.ProviderID) == "" || strings.TrimSpace(params.ModelID) == "" {
		return nil, errMobileDirectoryParams
	}
	if !b.hasControlTarget(params.v4MobileTarget) {
		return nil, errMobileControlTarget
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, errMobileControlDenied
	}
	var update struct {
		Outcome string `json:"outcome"`
	}
	if err := b.call(ctx, mobileNativeModelUpdate, params, &update); err != nil {
		var native *mobileBackendError
		if !errors.As(err, &native) {
			return nil, errMobileModelUnknown
		}
		switch native.Data.Kind {
		case "configuration_superseded":
			return nil, errMobileModelChanged
		case "invalid_params", "provider_failed":
			return nil, errMobileModelRejected
		default:
			return nil, errMobileModelUnknown
		}
	}
	if update.Outcome != "adopted" && update.Outcome != "unchanged" {
		return nil, errMobileModelUnknown
	}
	read := v4MobileModelRead{v4MobileTarget: params.v4MobileTarget}
	var current v4MobileModelState
	if err := b.call(ctx, mobileNativeModelGet, read, &current); err != nil {
		return nil, errMobileModelUnknown
	}
	model := current.modelFor(read)
	if model.ProviderID == "" || model.ModelID == "" {
		return nil, errMobileModelUnknown
	}
	if model != params.mobileModelTarget {
		return nil, errMobileModelChanged
	}
	return struct {
		OK bool `json:"ok"`
	}{true}, nil
}

type mobileUsageSnapshot struct {
	mobileModelTarget
	UsedTokens          uint64 `json:"usedTokens"`
	ContextWindowTokens uint64 `json:"contextWindowTokens"`
	Estimated           bool   `json:"estimated"`
}

type mobileUsageReply struct {
	SessionID string               `json:"sessionId"`
	Snapshot  *mobileUsageSnapshot `json:"snapshot,omitempty"`
}

func (b *mobileBusiness) contextUsage(ctx context.Context, raw json.RawMessage) (any, error) {
	var params struct {
		SessionID string `json:"sessionId"`
	}
	if readMobileParams(raw, &params) != nil || params.SessionID == "" {
		return nil, errMobileDirectoryParams
	}
	if b.active == nil || b.active.SessionID != params.SessionID || b.active.BranchID == "" {
		return nil, errMobileControlTarget
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, errMobileControlDenied
	}
	target := b.active.v4MobileTarget
	reply := mobileUsageReply{SessionID: params.SessionID}
	var usage struct {
		Through *uint64         `json:"through"`
		Used    json.RawMessage `json:"estimatedInputTokens"`
		Window  json.RawMessage `json:"contextWindow"`
	}
	if err := b.call(ctx, mobileNativeContextUsage, target, &usage); err != nil {
		var native *mobileBackendError
		if errors.As(err, &native) {
			switch native.Data.Kind {
			case "context_usage_unavailable", "context_not_configured", "context_model_failed":
				return reply, nil
			}
			if native.Code == -32601 {
				return reply, nil
			}
		}
		return nil, errMobileUsageRead
	}
	used, knownUsed := mobileUsageTokens(usage.Used)
	window, knownWindow := mobileUsageTokens(usage.Window)
	if usage.Through == nil || !knownUsed || !knownWindow || window == 0 {
		return reply, nil
	}
	read := v4MobileModelRead{v4MobileTarget: target, Through: usage.Through}
	var current v4MobileModelState
	if err := b.call(ctx, mobileNativeModelGet, read, &current); err != nil {
		return nil, errMobileUsageRead
	}
	model := current.modelFor(read)
	if model.ProviderID == "" || model.ModelID == "" ||
		b.eligibility != nil && !b.eligibility.allowsModel(model.ProviderID, model.ModelID) {
		return reply, nil
	}
	reply.Snapshot = &mobileUsageSnapshot{model, used, window, true}
	return reply, nil
}

func mobileUsageTokens(number json.RawMessage) (uint64, bool) {
	if len(number) == 0 || len(number) > 48 || (number[0] != '-' && (number[0] < '0' || number[0] > '9')) {
		return 0, false
	}
	wire := string(number)
	if start := strings.IndexAny(wire, "eE"); start >= 0 {
		exponent, err := strconv.Atoi(wire[start+1:])
		if err != nil || exponent < -400 || exponent > 400 {
			return 0, false
		}
	}
	exact, ok := new(big.Rat).SetString(wire)
	if !ok || !exact.IsInt() || !exact.Num().IsUint64() {
		return 0, false
	}
	value := exact.Num().Uint64()
	return value, value <= 9007199254740991
}
