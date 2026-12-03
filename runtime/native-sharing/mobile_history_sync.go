package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
)

const (
	mobileHistoryResumeCapability = "history_resume_v1"
	mobileHistoryForwardFeature   = "session.history.mobile.forward"
	mobileHistorySyncPageLimit    = 32
)

var errMobileHistoryAuthorization = errors.New("The authorization for this conversation is no longer current.")

type mobileHistoryTokens struct {
	key  []byte
	link string
}

type mobileHistoryPosition struct {
	v4MobileTarget
	After   uint64 `json:"after"`
	Through uint64 `json:"through,omitempty"`
	Link    string `json:"link,omitempty"`
}

func newMobileHistoryTokens(privateKey []byte, ticket accountTicket) mobileHistoryTokens {
	signer := hmac.New(sha256.New, privateKey)
	signer.Write([]byte("dim-mobile-history-v1:" + mobileTicketScope(ticket)))
	return mobileHistoryTokens{key: signer.Sum(nil), link: rand.Text()}
}

func (tokens mobileHistoryTokens) seal(position mobileHistoryPosition) string {
	wire, _ := json.Marshal(position)
	signer := hmac.New(sha256.New, tokens.key)
	signer.Write(wire)
	return base64.RawURLEncoding.EncodeToString(signer.Sum(wire))
}

func (tokens mobileHistoryTokens) open(token string) (mobileHistoryPosition, bool) {
	var position mobileHistoryPosition
	if len(token) > 4096 {
		return position, false
	}
	wire, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(wire) <= sha256.Size {
		return position, false
	}
	payload := wire[:len(wire)-sha256.Size]
	signer := hmac.New(sha256.New, tokens.key)
	signer.Write(payload)
	if !hmac.Equal(wire[len(payload):], signer.Sum(nil)) || json.Unmarshal(payload, &position) != nil {
		return position, false
	}
	return position, true
}

type mobileHistorySyncParams struct {
	v4MobileTarget
	Checkpoint string          `json:"checkpoint"`
	Page       json.RawMessage `json:"page,omitempty"`
}

type mobileHistoryChange struct {
	Op      string        `json:"op"`
	Message mobileMessage `json:"message"`
}

type mobileHistoryDelta struct {
	Kind           string                `json:"kind"`
	BaseCheckpoint string                `json:"baseCheckpoint"`
	Checkpoint     string                `json:"checkpoint"`
	Changes        []mobileHistoryChange `json:"changes"`
	NextPage       string                `json:"nextPage,omitempty"`
}

type mobileHistoryReset struct {
	Kind   string `json:"kind"`
	Reason string `json:"reason"`
}

func (b *mobileBusiness) historySync(ctx context.Context, raw json.RawMessage) (any, error) {
	var params mobileHistorySyncParams
	if err := readMobileParams(raw, &params); err != nil || params.SessionID == "" || params.BranchID == "" || params.Checkpoint == "" {
		return nil, errMobileDirectoryParams
	}
	if err := b.inputAuthorize(ctx); err != nil {
		return nil, errMobileHistoryAuthorization
	}
	target := params.v4MobileTarget
	checkpoint, ok := b.historyTokens.open(params.Checkpoint)
	if !ok || checkpoint.Link != "" || checkpoint.Through != 0 {
		return mobileHistoryReset{"reset", "checkpoint_invalid"}, nil
	}
	if checkpoint.v4MobileTarget != target {
		return mobileHistoryReset{"reset", "target_changed"}, nil
	}
	after := checkpoint.After
	request := v4MobileHistoryParams{v4MobileTarget: target, Limit: mobileHistorySyncPageLimit, After: &after}
	if params.Page != nil {
		var token string
		if json.Unmarshal(params.Page, &token) != nil || token == "" {
			return nil, errMobileDirectoryParams
		}
		page, ok := b.historyTokens.open(token)
		if !ok || page.Link != b.historyTokens.link || page.v4MobileTarget != target || page.After != after || page.Through <= after {
			return mobileHistoryReset{"reset", "page_expired"}, nil
		}
		request.Through = &page.Through
	}

	var page v4MobilePage
	if err := b.call(ctx, "session.history.mobile", request, &page); err != nil {
		if errors.Is(err, errMobileBackendInvalidParams) {
			return mobileHistoryReset{"reset", "checkpoint_invalid"}, nil
		}
		return nil, err
	}
	if page.Items == nil || page.Through == nil || page.NextAfter == nil || page.Done == nil || page.NextBefore != nil ||
		(page.Source != "live_owner" && page.Source != "persisted") ||
		(request.Through != nil && *request.Through != *page.Through) ||
		*page.NextAfter < after || *page.NextAfter > *page.Through || *page.Done != (*page.NextAfter == *page.Through) ||
		(!*page.Done && *page.NextAfter == after) {
		return nil, errMobileHistoryIncomplete
	}

	changes := []mobileHistoryChange{}
	changed := make(map[string]bool)
	needsContext := false
	next := *page.NextAfter
	previous := after
	for _, fact := range page.Items {
		if !fact.valid() || fact.Sequence <= previous || fact.Sequence > next {
			return nil, errMobileHistoryIncomplete
		}
		previous = fact.Sequence
		switch fact.Kind {
		case "user":
			changed[mobileMessageID(target, "user", fact.ID)] = true
		case "text", "thinking", "tool_calls":
			if fact.RequestID == "" {
				return nil, errMobileHistoryIncomplete
			}
			changed[mobileMessageID(target, "assistant", fact.RequestID)] = true
			needsContext = true
		case "tool_results":
			changed[mobileMessageID(target, "result", fact.ID)] = true
		case "turn_start", "turn_end", "tool_start", "tool_completed":
		default:
			return mobileHistoryReset{"reset", "projection_changed"}, nil
		}
	}
	if len(changed) != 0 {
		var rows []mobileMessage
		if needsContext {
			// A delta can start halfway through an assistant row. Rebuild its
			// complete contents at the end of this page.
			window, _, err := b.historyPage(ctx, target, mobileHistoryCursor{through: &next}, mobileHistoryLimit, nil)
			if errors.Is(err, errMobileHistoryIncomplete) {
				return mobileHistoryReset{"reset", "window_required"}, nil
			}
			if err != nil {
				return nil, err
			}
			rows = window.Messages
		} else {
			var err error
			rows, err = mobileHistoryRows(target, page.Items)
			if err != nil {
				return nil, err
			}
			b.projectInputIDs(target, rows)
		}
		for _, row := range rows {
			if changed[row.ID] {
				changes = append(changes, mobileHistoryChange{"upsert", row})
				delete(changed, row.ID)
			}
		}
		if len(changed) != 0 {
			return mobileHistoryReset{"reset", "window_required"}, nil
		}
	}
	delta := mobileHistoryDelta{
		Kind: "delta", BaseCheckpoint: params.Checkpoint, Changes: changes,
		Checkpoint: b.historyTokens.seal(mobileHistoryPosition{v4MobileTarget: target, After: next}),
	}
	if !*page.Done {
		delta.NextPage = b.historyTokens.seal(mobileHistoryPosition{v4MobileTarget: target, After: next, Through: *page.Through, Link: b.historyTokens.link})
	}
	if wire, err := json.Marshal(delta); err != nil || len(wire) > mobileReplyBytes {
		return mobileHistoryReset{"reset", "window_required"}, nil
	}
	return delta, nil
}
