package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"

	"github.com/google/uuid"
)

const (
	mobileInputCapability        = "input_accepted_v1"
	mobileIOSExecutionCapability = "ios_execution_policy_v1"
	mobileIOSSubmitMethod        = "session.submit.ios"
)

type mobileInputTarget struct {
	SessionID   string             `json:"sessionId,omitempty"`
	BranchID    string             `json:"branchId,omitempty"`
	WorkspaceID string             `json:"workspaceId,omitempty"`
	Model       *mobileModelTarget `json:"model,omitempty"`
}

type mobileInputAttachment struct {
	ID        string `json:"uploadId"`
	Name      string `json:"name"`
	MediaType string `json:"mediaType"`
	Size      uint64 `json:"size"`
}

type mobileInputRequest struct {
	ID          string                  `json:"clientMessageId"`
	Target      json.RawMessage         `json:"target"`
	Message     *string                 `json:"message"`
	Attachments []mobileInputAttachment `json:"attachments"`
}

type mobileInputReply struct {
	State   string `json:"state"`
	ID      string `json:"clientMessageId"`
	Session string `json:"sessionId,omitempty"`
	Branch  string `json:"branchId,omitempty"`
	Input   string `json:"input,omitempty"`
	Event   string `json:"inputEventId,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

type v4MobileCreate struct {
	Cwd         string               `json:"cwd"`
	Interactive bool                 `json:"interactive"`
	Model       *v4MobileCreateModel `json:"model,omitempty"`
}

type v4MobileCreateModel struct {
	Provider string `json:"provider"`
	Model    string `json:"modelId"`
}

type v4MobileInputLookup struct {
	v4MobileTarget
	UUID string `json:"submissionId"`
}

type v4MobileSubmit struct {
	v4MobileInputLookup
	Mode string             `json:"mode"`
	Text string             `json:"text,omitempty"`
	User *v4MobileUserInput `json:"user,omitempty"`
}

type v4MobileIOSSubmit struct {
	v4MobileInputLookup
	Text   string `json:"text"`
	Policy struct {
		Owner        string           `json:"owner"`
		ClientPolicy accountIOSPolicy `json:"clientPolicy"`
	} `json:"policy"`
}

type v4MobileInputReceipt struct {
	Status              string `json:"status"`
	ExecutionAuthorized bool   `json:"executionAuthorized"`
	ExecutionRejection  string `json:"executionRejection"`
	Event               struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Name string `json:"name"`
		Data struct {
			UUID string `json:"submission_id"`
		} `json:"data"`
	} `json:"event"`
}

var errMobileInputParams = errors.New("Specify a valid input identifier, original target and message.")

func decodeMobileInput(raw json.RawMessage, value any) error {
	if len(raw) == 0 || readMobileParams(raw, value) != nil {
		return errMobileInputParams
	}
	return nil
}

func mobileClientUUID(text string) (uuid.UUID, error) {
	id, err := uuid.Parse(text)
	if err != nil || !strings.EqualFold(id.String(), text) {
		return uuid.Nil, errMobileInputParams
	}
	return id, nil
}

func parseMobileInputTarget(raw json.RawMessage) (mobileInputTarget, error) {
	var existing v4MobileTarget
	if decodeMobileInput(raw, &existing) == nil &&
		strings.TrimSpace(existing.SessionID) != "" && strings.TrimSpace(existing.BranchID) != "" {
		return mobileInputTarget{SessionID: existing.SessionID, BranchID: existing.BranchID}, nil
	}
	var created struct {
		WorkspaceID string          `json:"workspaceId"`
		Model       json.RawMessage `json:"model"`
	}
	if decodeMobileInput(raw, &created) != nil || strings.TrimSpace(created.WorkspaceID) == "" {
		return mobileInputTarget{}, errMobileInputParams
	}
	target := mobileInputTarget{WorkspaceID: created.WorkspaceID}
	if created.Model != nil {
		var model mobileModelTarget
		if decodeMobileInput(created.Model, &model) != nil ||
			strings.TrimSpace(model.ProviderID) == "" || strings.TrimSpace(model.ModelID) == "" {
			return mobileInputTarget{}, errMobileInputParams
		}
		target.Model = &model
	}
	return target, nil
}

func (b *mobileBusiness) sendInput(ctx context.Context, raw json.RawMessage) (mobileInputReply, error) {
	var params mobileInputRequest
	if err := decodeMobileInput(raw, &params); err != nil {
		return mobileInputReply{}, err
	}
	if params.Message == nil || strings.TrimSpace(*params.Message) == "" && len(params.Attachments) == 0 {
		return mobileInputReply{}, errMobileInputParams
	}
	target, err := parseMobileInputTarget(params.Target)
	if err != nil {
		return mobileInputReply{}, err
	}
	return b.submitPhoneInput(ctx, params.ID, target, *params.Message, params.Attachments, false)
}

func (b *mobileBusiness) submitPhoneInput(ctx context.Context, id string, target mobileInputTarget, message string, attachments []mobileInputAttachment, steer bool) (mobileInputReply, error) {
	nativeID, err := b.input.operationID(id, steer)
	if err != nil {
		return mobileInputReply{}, err
	}
	wire, err := json.Marshal(struct {
		Target      mobileInputTarget
		Message     string
		Attachments []mobileInputAttachment `json:",omitempty"`
		Steer       bool                    `json:",omitempty"`
	}{target, message, attachments, steer})
	if err != nil {
		return mobileInputReply{}, err
	}
	intent := sha256.Sum256(wire)
	record := mobileInputRecord{
		ID: id, NativeID: nativeID, Steer: steer, Intent: hex.EncodeToString(intent[:]), Original: target,
		Target: v4MobileTarget{SessionID: target.SessionID, BranchID: target.BranchID}, Phase: inputSubmitting,
	}
	hasFiles := len(attachments) != 0
	if hasFiles && b.attachments != nil {
		unlock, err := b.attachments.lock(ctx, nativeID.String())
		if err != nil {
			return mobileInputReply{State: "unknown", ID: id}, nil
		}
		defer unlock()
	}
	resumeFiles := false
	prior, err := b.input.find(record.NativeID)
	if err == nil {
		if prior.Intent != record.Intent {
			return mobileInputReply{State: "conflict", ID: id, Reason: "intent_changed"}, nil
		}
		resumeFiles = hasFiles && b.attachments != nil && prior.Phase == inputCreated
		if prior.Phase != inputNotWritten && !resumeFiles {
			return b.inputReceipt(ctx, prior, id), nil
		}
		if resumeFiles {
			record = prior
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return mobileInputReply{State: "unknown", ID: id}, nil
	}
	notWritten := mobileInputReply{State: "notWritten", ID: id}
	if hasFiles {
		if b.attachments == nil || steer || b.eligibility != nil {
			notWritten.Reason = "attachments_unavailable"
			return notWritten, nil
		}
		if err := b.validateInputAttachments(record, attachments); err != nil {
			if resumeFiles && record.Original.WorkspaceID != "" {
				return b.inputReceipt(ctx, record, id), nil
			}
			notWritten.Reason = mobileAttachmentReason(err)
			return notWritten, nil
		}
	}
	var cwd string
	model := target.Model
	if target.WorkspaceID != "" && !resumeFiles {
		cwd = b.directory.workspace[target.WorkspaceID]
		if cwd == "" && hasFiles {
			if b.inputAuthorize(ctx) != nil {
				notWritten.Reason = "authorization_changed"
				return notWritten, nil
			}
			cwd, err = b.directory.restoreAttachmentWorkspace(ctx, target.WorkspaceID)
			if err != nil {
				cwd = ""
			}
		}
		if cwd == "" {
			notWritten.Reason = "workspace_unavailable"
			return notWritten, nil
		}
		if b.eligibility != nil {
			model = b.selectIOSInputModel(ctx, model)
			if model == nil {
				notWritten.Reason = "execution_authorization_unavailable"
				return notWritten, nil
			}
		}
		record.Phase = inputCreating
	} else if target.WorkspaceID == "" && (b.active == nil || b.active.v4MobileTarget != record.Target) {
		notWritten.Reason = "target_changed"
		return notWritten, nil
	}
	if !resumeFiles {
		var dispatch bool
		record, dispatch, err = b.input.claim(ctx, record)
		if errors.Is(err, errMobileInputConflict) {
			return mobileInputReply{State: "conflict", ID: id, Reason: "intent_changed"}, nil
		}
		if err != nil {
			return mobileInputReply{State: "unknown", ID: id}, nil
		}
		if !dispatch {
			return b.inputReceipt(ctx, record, id), nil
		}
	}
	if err := b.inputAuthorize(ctx); err != nil {
		return b.inputRejected(record, "authorization_changed"), nil
	}
	if record.Phase == inputCreating {
		var created struct {
			SessionID string `json:"sessionId"`
		}
		nativeParams := v4MobileCreate{Cwd: cwd, Interactive: true}
		if model != nil {
			nativeParams.Model = &v4MobileCreateModel{Provider: model.ProviderID, Model: model.ModelID}
		}
		if err := b.call(ctx, "session.create", nativeParams, &created); err != nil || created.SessionID == "" {
			return mobileInputReply{State: "unknown", ID: record.ID}, nil
		}
		record.Target.SessionID = created.SessionID
		record.Phase = inputCreated
		if err := b.input.save(record); err != nil {
			return mobileInputReply{State: "unknown", ID: record.ID}, nil
		}
	}
	if record.Phase == inputCreated && record.Target.BranchID == "" {
		reply, err := b.loadSession(ctx, mobileLoadParams{
			SessionID: record.Target.SessionID, ProjectID: target.WorkspaceID, IncludeTarget: true,
		}, 50, false)
		if err != nil || reply.BranchID == "" || b.inputAuthorize(ctx) != nil {
			return record.reply(record.ID), nil
		}
		record.Target.BranchID = reply.BranchID
		if !hasFiles {
			record.Phase = inputSubmitting
		}
		if err := b.input.save(record); err != nil {
			return mobileInputReply{State: "unknown", ID: record.ID}, nil
		}
	}
	lookup := v4MobileInputLookup{record.Target, record.NativeID.String()}
	var receipt v4MobileInputReceipt
	method := "session.submit"
	mode := "queue"
	if steer {
		mode = "steer"
	}
	submission := v4MobileSubmit{v4MobileInputLookup: lookup, Mode: mode, Text: message}
	if hasFiles {
		submission.User, err = b.attachmentContent(ctx, record.Target, message, attachments)
		if err != nil {
			return b.inputRejected(record, mobileAttachmentReason(err)), nil
		}
		if b.inputAuthorize(ctx) != nil {
			return b.inputRejected(record, "authorization_changed"), nil
		}
		submission.Text = ""
		record.Phase = inputSubmitting
		if err := b.input.save(record); err != nil {
			return mobileInputReply{State: "unknown", ID: record.ID}, nil
		}
	}
	var nativeParams any = submission
	if policy := b.eligibility; policy != nil {
		input := v4MobileIOSSubmit{v4MobileInputLookup: lookup, Text: message}
		input.Policy.Owner = policy.Owner
		input.Policy.ClientPolicy = policy.ClientPolicy
		method, nativeParams = mobileIOSSubmitMethod, input
	}
	if err := b.call(ctx, method, nativeParams, &receipt); err != nil {
		var failure *mobileBackendError
		if errors.As(err, &failure) {
			switch failure.Data.Kind {
			case "invalid_params", "session_invalid_input", "session_closed", "session_build_failed", "service_reloading", "unknown_method", "input_blocked":
				return b.inputRejected(record, failure.Data.Kind), nil
			case "submission_ambiguous":
				return mobileInputReply{State: "conflict", ID: record.ID, Reason: "input_ambiguous"}, nil
			}
		}
		return record.reply(record.ID), nil
	}
	if receipt.matches(record.NativeID) {
		if b.eligibility != nil {
			return b.inputReceipt(ctx, record, record.ID), nil
		}
		record.Phase, record.Event = inputAccepted, receipt.Event.ID
		_ = b.input.save(record)
	}
	return record.reply(record.ID), nil
}

func (b *mobileBusiness) selectIOSInputModel(ctx context.Context, selected *mobileModelTarget) *mobileModelTarget {
	if selected != nil && !b.eligibility.allowsModel(selected.ProviderID, selected.ModelID) {
		return nil
	}
	catalog, err := b.modelList(ctx, nil)
	if err != nil {
		return nil
	}
	for _, provider := range catalog.Providers {
		for _, id := range provider.EnabledModelIDs {
			if selected == nil || *selected == (mobileModelTarget{provider.ID, id}) {
				return &mobileModelTarget{provider.ID, id}
			}
		}
	}
	return nil
}

func (b *mobileBusiness) inputRejected(record mobileInputRecord, reason string) mobileInputReply {
	if record.Original.WorkspaceID != "" && record.Target.SessionID != "" {
		record.Phase = inputCreated
	} else {
		record.Phase, record.Reason = inputNotWritten, reason
	}
	_ = b.input.save(record)
	return record.reply(record.ID)
}

func (b *mobileBusiness) sendStatus(ctx context.Context, raw json.RawMessage) (mobileInputReply, error) {
	var params struct {
		ID string `json:"clientMessageId"`
	}
	if err := decodeMobileInput(raw, &params); err != nil {
		return mobileInputReply{}, err
	}
	id, err := mobileClientUUID(params.ID)
	if err != nil {
		return mobileInputReply{}, err
	}
	record, err := b.input.find(b.input.nativeID(id))
	if err != nil {
		return mobileInputReply{State: "unknown", ID: params.ID}, nil
	}
	return b.inputReceipt(ctx, record, params.ID), nil
}

func (b *mobileBusiness) inputReceipt(ctx context.Context, record mobileInputRecord, id string) mobileInputReply {
	if err := b.inputAuthorize(ctx); err != nil {
		return mobileInputReply{State: "unknown", ID: id}
	}
	if record.Phase == inputSubmitting && record.Target.SessionID != "" && record.Target.BranchID != "" {
		var receipt v4MobileInputReceipt
		err := b.call(ctx, "session.input_lookup", v4MobileInputLookup{record.Target, record.NativeID.String()}, &receipt)
		var failure *mobileBackendError
		if errors.As(err, &failure) && failure.Data.Kind == "submission_ambiguous" {
			return mobileInputReply{State: "conflict", ID: id, Reason: "input_ambiguous"}
		}
		if err == nil && receipt.Status == "accepted" && receipt.matches(record.NativeID) {
			if b.eligibility == nil {
				record.Phase, record.Event = inputAccepted, receipt.Event.ID
			} else {
				switch {
				case receipt.ExecutionAuthorized && receipt.ExecutionRejection == "":
					record.Phase = inputAccepted
				case !receipt.ExecutionAuthorized &&
					(receipt.ExecutionRejection == "execution_authorization_unavailable" ||
						receipt.ExecutionRejection == "execution_authorization_denied"):
					record.Phase, record.Reason = inputExecutionRejected, receipt.ExecutionRejection
				default:
					return record.reply(id)
				}
				record.Event = receipt.Event.ID
			}
			_ = b.input.save(record)
		}
	}
	return record.reply(id)
}

func (r v4MobileInputReceipt) matches(id uuid.UUID) bool {
	return r.Event.ID != "" && r.Event.Type == "input" && r.Event.Name == "message" && r.Event.Data.UUID == id.String()
}

func (r mobileInputRecord) reply(id string) mobileInputReply {
	result := mobileInputReply{State: "unknown", ID: id}
	switch r.Phase {
	case inputAccepted:
		result.State, result.Event = "accepted", r.Event
		result.Session, result.Branch = r.Target.SessionID, r.Target.BranchID
	case inputExecutionRejected:
		result.State, result.Event, result.Reason = "executionRejected", r.Event, r.Reason
		result.Session, result.Branch = r.Target.SessionID, r.Target.BranchID
	case inputNotWritten:
		result.State, result.Reason = "notWritten", r.Reason
	case inputCreated:
		result.State, result.Session, result.Branch, result.Input = "created", r.Target.SessionID, r.Target.BranchID, "notSubmitted"
	case inputSubmitting:
		if r.Original.WorkspaceID != "" && r.Target.SessionID != "" && r.Target.BranchID != "" {
			result.State, result.Session, result.Branch, result.Input = "created", r.Target.SessionID, r.Target.BranchID, "unknown"
		}
	}
	return result
}
