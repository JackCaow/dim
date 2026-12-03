package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"mime"
	"regexp"
	"strings"
)

const mobileAttachmentCapability = "attachment_slot_resume_v1"

var mobileAttachmentDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

type mobileAttachmentUploadParams struct {
	SessionID     string                  `json:"sessionId"`
	CreateSession *mobileAttachmentCreate `json:"createSession"`
	Operation     string                  `json:"clientMessageId"`
	Index         *uint64                 `json:"attachmentIndex"`
	Digest        string                  `json:"contentDigest"`
	ID            string                  `json:"uploadId"`
	Name          string                  `json:"name"`
	MediaType     string                  `json:"mediaType"`
	Size          int64                   `json:"size"`
	Offset        *int64                  `json:"offset"`
	Base64        *string                 `json:"base64"`
	EOF           *bool                   `json:"eof"`
}

type mobileAttachmentCreate struct {
	Operation     string `json:"clientMessageId"`
	WorkspaceHash string `json:"workspaceRootHash"`
	EndpointID    string `json:"endpointId"`
	ProjectID     string `json:"projectId"`
}

type mobileAttachmentUploadReply struct {
	ID       string `json:"uploadId"`
	Offset   int64  `json:"nextOffset"`
	Complete bool   `json:"complete"`
}

func mobileAttachmentIsImage(mediaType string) bool {
	return strings.HasPrefix(strings.ToLower(mediaType), "image/")
}

func (b *mobileBusiness) attachmentUpload(ctx context.Context, raw json.RawMessage) (mobileAttachmentUploadReply, error) {
	var empty mobileAttachmentUploadReply
	var params mobileAttachmentUploadParams
	if decodeMobileInput(raw, &params) != nil || (params.SessionID == "") == (params.CreateSession == nil) ||
		params.Index == nil || *params.Index > 9007199254740991 || params.Offset == nil || params.Base64 == nil || params.EOF == nil ||
		params.Size <= 0 || params.Size > mobileAttachmentMaxBytes || *params.Offset < 0 || *params.Offset > params.Size ||
		!mobileAttachmentDigest.MatchString(params.Digest) || strings.TrimSpace(params.Name) == "" || len(params.Name) > 1024 ||
		strings.ContainsAny(params.Name, "/\\\x00\r\n") || len(params.MediaType) > 255 {
		return empty, errMobileAttachmentParams
	}
	if _, _, err := mime.ParseMediaType(params.MediaType); err != nil || !strings.Contains(params.MediaType, "/") {
		return empty, errMobileAttachmentParams
	}
	chunk, err := base64.StdEncoding.Strict().DecodeString(*params.Base64)
	if err != nil || int64(len(chunk)) > params.Size-*params.Offset ||
		(*params.EOF && *params.Offset+int64(len(chunk)) != params.Size) || (!*params.EOF && len(chunk) == 0) {
		return empty, errMobileAttachmentParams
	}
	target, operation := mobileInputTarget{}, params.Operation
	if create := params.CreateSession; create != nil {
		project := strings.TrimPrefix(create.ProjectID, b.endpointID+":")
		workspace := create.WorkspaceHash
		if workspace == "" {
			workspace = project
		}
		if (operation != "" && operation != create.Operation) ||
			(create.EndpointID != "" && create.EndpointID != b.endpointID) ||
			(project != "" && project != workspace) ||
			!validMobileWorkspaceHash(workspace) {
			return empty, errMobileAttachmentParams
		}
		operation, target.WorkspaceID = create.Operation, workspace
	} else {
		if b.active == nil || b.active.SessionID != params.SessionID || b.active.BranchID == "" {
			return empty, errMobileAttachmentParams
		}
		target.SessionID, target.BranchID = b.active.SessionID, b.active.BranchID
	}
	nativeID, err := b.input.operationID(operation, false)
	if err != nil {
		return empty, errMobileAttachmentParams
	}
	id := mobileAttachmentID(nativeID, *params.Index)
	if params.ID != "" && params.ID != id {
		return empty, errMobileAttachmentConflict
	}
	unlock, err := b.attachments.lock(ctx, nativeID.String())
	if err != nil {
		return empty, err
	}
	defer unlock()
	if err := b.inputAuthorize(ctx); err != nil {
		return empty, errMobileControlDenied
	}
	if target.WorkspaceID != "" {
		if _, err := b.directory.restoreAttachmentWorkspace(ctx, target.WorkspaceID); err != nil {
			return empty, err
		}
	}
	slot := mobileAttachmentSlot{nativeID, *params.Index, target, mobileInputAttachment{
		ID: id, Name: params.Name, MediaType: params.MediaType, Size: uint64(params.Size),
	}, params.Digest}
	record, err := b.attachments.stage(ctx, slot, *params.Offset, chunk, *params.EOF)
	if err != nil {
		return empty, err
	}
	if record.Importing != nil && record.Imported == nil {
		return empty, errMobileAttachmentPending
	}
	if record.Staged && target.SessionID != "" {
		_, err = b.attachments.importFile(ctx, id, b.active.v4MobileTarget, b.fileImport, b.inputAuthorize)
		if err != nil {
			return empty, err
		}
	}
	if err := b.inputAuthorize(ctx); err != nil {
		return empty, errMobileControlDenied
	}
	return mobileAttachmentUploadReply{id, record.Offset, record.Staged}, nil
}

func (b *mobileBusiness) validateInputAttachments(operation mobileInputRecord, refs []mobileInputAttachment) error {
	if b.attachments == nil || operation.Steer || b.eligibility != nil {
		return errMobileAttachmentParams
	}
	target := operation.Original
	target.Model = nil
	for index, ref := range refs {
		if ref.ID != mobileAttachmentID(operation.NativeID, uint64(index)) {
			return errMobileAttachmentConflict
		}
		saved, err := b.attachments.read(ref.ID)
		if err != nil || saved.Slot.Target != target || saved.Slot.Ref != ref {
			return errMobileAttachmentConflict
		}
		if !saved.Staged {
			if saved.Released {
				return mobileAttachmentExpired{}
			}
			return errMobileAttachmentConflict
		}
		if saved.Importing != nil && saved.Imported == nil {
			return errMobileAttachmentPending
		}
		if target.SessionID != "" && (saved.Imported == nil || *saved.Importing != operation.Target) {
			return errMobileAttachmentConflict
		}
	}
	return nil
}

type v4MobileContentBlock struct {
	Type   string             `json:"type"`
	Text   string             `json:"text,omitempty"`
	Source *mobileNativeImage `json:"source,omitempty"`
}

type v4MobileUserInput struct {
	Content []v4MobileContentBlock `json:"content"`
}

var mobileAttachmentTextLabel = strings.NewReplacer("\\", "\\\\", "[", "\\[", "]", "\\]")
var mobileAttachmentLinkPath = strings.NewReplacer("<", "%3C", ">", "%3E", "\r", "%0D", "\n", "%0A")

func (b *mobileBusiness) attachmentContent(ctx context.Context, target v4MobileTarget, message string, refs []mobileInputAttachment) (*v4MobileUserInput, error) {
	user := &v4MobileUserInput{}
	if message != "" {
		user.Content = append(user.Content, v4MobileContentBlock{Type: "text", Text: message})
	}
	for _, ref := range refs {
		if err := b.inputAuthorize(ctx); err != nil {
			return nil, errMobileControlDenied
		}
		file, err := b.attachments.importFile(ctx, ref.ID, target, b.fileImport, b.inputAuthorize)
		if err != nil {
			return nil, err
		}
		if file.Image != nil {
			user.Content = append(user.Content, v4MobileContentBlock{Type: "image", Source: file.Image})
		} else {
			link := "[" + mobileAttachmentTextLabel.Replace(ref.Name) + "](<" + mobileAttachmentLinkPath.Replace(file.Path) + ">)"
			user.Content = append(user.Content, v4MobileContentBlock{Type: "text", Text: link})
		}
	}
	return user, nil
}

func mobileAttachmentReason(err error) string {
	var expired mobileAttachmentExpired
	if errors.As(err, &expired) {
		return "attachment_staging_expired"
	}
	if errors.Is(err, errMobileAttachmentPending) {
		return "attachment_import_unknown"
	}
	if errors.Is(err, errMobileControlDenied) {
		return "authorization_changed"
	}
	return "attachment_unavailable"
}
