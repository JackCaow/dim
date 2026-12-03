package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
)

const (
	mobileQuestionCapability = "question_replay_v1"
	mobileQuestionTool       = "ask_user"
	mobileQuestionPending    = "session.question.pending"
	mobileQuestionRespond    = "session.question.respond"
)

var (
	errMobileQuestionInventory = errors.New("Pending questions could not be read. Reopen the conversation to try again.")
	errMobileQuestionParams    = errors.New("The answer does not match the choices for this question.")
	errMobileQuestionMissing   = errors.New("This question is no longer available for an answer.")
	errMobileQuestionUnknown   = errors.New("The answer could not be confirmed. Check the current question.")
)

type mobileQuestionState struct {
	through uint64
	replay  bool
	cards   []mobileQuestionCard
	bytes   int
}

type mobileQuestionOption struct {
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

type mobileQuestion struct {
	ID          string                 `json:"id"`
	Header      string                 `json:"header"`
	Text        string                 `json:"question"`
	MultiSelect bool                   `json:"multiSelect"`
	AllowCustom bool                   `json:"allowCustomAnswer"`
	Options     []mobileQuestionOption `json:"options"`
}

type mobileQuestionCard struct {
	id        string
	batchID   string
	requestID string
	callID    string
	questions []mobileQuestion
	bytes     int
}

type mobileAskRef struct {
	SessionID string `json:"sessionId"`
	AskID     string `json:"askId"`
}

func (card mobileQuestionCard) requested(sessionID string) mobileNotification {
	return mobileNotification{"2.0", "event/ask:requested", struct {
		mobileAskRef
		Questions []mobileQuestion `json:"questions"`
	}{mobileAskRef{sessionID, card.id}, card.questions}}
}

type v4MobileQuestionBatch struct {
	EventID   string         `json:"eventId"`
	Sequence  uint64         `json:"sequence"`
	RequestID string         `json:"requestId"`
	Calls     []v4MobileCall `json:"calls"`
}

func (b *mobileBusiness) readQuestions(ctx context.Context, target v4MobileTarget, earliest uint64) (*mobileQuestionState, error) {
	var api struct {
		Methods []struct {
			Name     string `json:"name"`
			Mutating bool   `json:"mutating"`
		} `json:"methods"`
	}
	if err := b.call(ctx, "session.methods", struct {
		SessionID string `json:"sessionId"`
	}{target.SessionID}, &api); err != nil || api.Methods == nil {
		return nil, errMobileQuestionInventory
	}
	var pending, respond bool
	for _, method := range api.Methods {
		pending = pending || method.Name == mobileQuestionPending && !method.Mutating
		respond = respond || method.Name == mobileQuestionRespond && method.Mutating
	}
	if !pending || !respond {
		return nil, nil
	}
	state := &mobileQuestionState{replay: true}
	params := struct {
		v4MobileTarget
		Through *uint64         `json:"through,omitempty"`
		After   json.RawMessage `json:"after,omitempty"`
	}{v4MobileTarget: target}
	var last uint64
	for range mobileHistoryReads {
		var page struct {
			BranchID string                  `json:"branchId"`
			Through  *uint64                 `json:"through"`
			Batches  []v4MobileQuestionBatch `json:"batches"`
			Next     json.RawMessage         `json:"next"`
		}
		if err := b.call(ctx, mobileQuestionPending, params, &page); err != nil ||
			page.BranchID != target.BranchID || page.Through == nil || *page.Through < earliest ||
			(params.Through != nil && *page.Through != *params.Through) || page.Batches == nil {
			return nil, errMobileQuestionInventory
		}
		state.through = *page.Through
		for _, batch := range page.Batches {
			if batch.Sequence <= last || batch.Sequence > state.through || len(batch.Calls) == 0 {
				return nil, errMobileQuestionInventory
			}
			last = batch.Sequence
			for _, call := range batch.Calls {
				if call.Name != mobileQuestionTool || state.add(target, batch.EventID, batch.RequestID, call) != nil {
					return nil, errMobileQuestionInventory
				}
			}
		}
		if string(page.Next) == "null" {
			return state, nil
		}
		if len(page.Next) == 0 || page.Next[0] != '{' || len(page.Batches) == 0 || string(page.Next) == string(params.After) {
			return nil, errMobileQuestionInventory
		}
		params.Through, params.After = page.Through, page.Next
	}
	return nil, errMobileQuestionInventory
}

func (state *mobileQuestionState) add(target v4MobileTarget, batchID, requestID string, call v4MobileCall) error {
	if batchID == "" || requestID == "" || !call.valid() || len(state.cards) >= mobileNoticeLimit ||
		state.bytes+len(call.Input) > mobileHistoryBytes {
		return errMobileQuestionInventory
	}
	id := mobileMessageID(target, "ask", requestID, call.ID)
	if slices.ContainsFunc(state.cards, func(card mobileQuestionCard) bool { return card.id == id }) {
		return errMobileQuestionInventory
	}
	var input struct {
		Questions []struct {
			ID          *string                `json:"id"`
			Header      string                 `json:"header"`
			Text        string                 `json:"question"`
			MultiSelect bool                   `json:"multiSelect"`
			AllowCustom *bool                  `json:"allowCustom"`
			Options     []mobileQuestionOption `json:"options"`
		} `json:"questions"`
	}
	if readMobileParams(call.Input, &input) != nil || len(input.Questions) < 1 || len(input.Questions) > 4 {
		return errMobileQuestionInventory
	}
	card := mobileQuestionCard{id: id, batchID: batchID, requestID: requestID, callID: call.ID, bytes: len(call.Input)}
	ids := make(map[string]bool, len(input.Questions))
	for i, item := range input.Questions {
		questionID := strconv.Itoa(i + 1)
		if item.ID != nil {
			questionID = *item.ID
		}
		if questionID == "" || ids[questionID] || strings.TrimSpace(item.Text) == "" || len(item.Options) < 2 || len(item.Options) > 6 {
			return errMobileQuestionInventory
		}
		ids[questionID] = true
		labels := make(map[string]bool, len(item.Options))
		for _, option := range item.Options {
			if strings.TrimSpace(option.Label) == "" || labels[option.Label] {
				return errMobileQuestionInventory
			}
			labels[option.Label] = true
		}
		custom := item.AllowCustom == nil || *item.AllowCustom
		card.questions = append(card.questions, mobileQuestion{questionID, item.Header, item.Text, item.MultiSelect, custom, item.Options})
	}
	state.cards = append(state.cards, card)
	state.bytes += card.bytes
	return nil
}

func (active *mobileSubscription) questionFacts(event v4MobileFact, send func(mobileNotification) error) error {
	state := active.questions
	if event.Sequence <= state.through {
		return nil
	}
	state.through = event.Sequence
	switch event.Kind {
	case "tool_calls":
		if !event.Dispatched {
			return nil
		}
		for _, call := range event.Calls {
			if call.Name != mobileQuestionTool {
				continue
			}
			if err := state.add(active.v4MobileTarget, event.ID, event.RequestID, call); err != nil {
				return err
			}
			if send != nil {
				if err := send(state.cards[len(state.cards)-1].requested(active.SessionID)); err != nil {
					return err
				}
			}
		}
	case "tool_results":
		for i := 0; i < len(state.cards); {
			card := state.cards[i]
			if card.batchID != event.CallEventID || card.requestID != event.RequestID {
				i++
				continue
			}
			state.cards = slices.Delete(state.cards, i, i+1)
			state.bytes -= card.bytes
			if send != nil {
				if err := send(mobileNotification{"2.0", "event/ask:cancelled", mobileAskRef{active.SessionID, card.id}}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type v4MobileQuestionAnswer struct {
	QuestionID string   `json:"questionId"`
	Selected   []string `json:"selected"`
	Custom     string   `json:"custom,omitempty"`
}

func (card mobileQuestionCard) answers(values map[string][]string) ([]v4MobileQuestionAnswer, error) {
	if len(values) != len(card.questions) {
		return nil, errMobileQuestionParams
	}
	answers := make([]v4MobileQuestionAnswer, 0, len(card.questions))
	for _, question := range card.questions {
		chosen := values[question.ID]
		if len(chosen) == 0 || (!question.MultiSelect && len(chosen) != 1) || len(chosen) > len(question.Options)+1 {
			return nil, errMobileQuestionParams
		}
		answer := v4MobileQuestionAnswer{QuestionID: question.ID, Selected: []string{}}
		seen := make(map[string]bool, len(chosen))
		for _, value := range chosen {
			if strings.TrimSpace(value) == "" || seen[value] {
				return nil, errMobileQuestionParams
			}
			seen[value] = true
			if slices.ContainsFunc(question.Options, func(o mobileQuestionOption) bool { return o.Label == value }) {
				answer.Selected = append(answer.Selected, value)
			} else if question.AllowCustom && answer.Custom == "" {
				answer.Custom = value
			} else {
				return nil, errMobileQuestionParams
			}
		}
		answers = append(answers, answer)
	}
	return answers, nil
}

func (b *mobileBusiness) answerQuestion(ctx context.Context, raw json.RawMessage, declined bool) (any, error) {
	var ref mobileAskRef
	var values map[string][]string
	if declined {
		if readMobileParams(raw, &ref) != nil {
			return nil, errMobileQuestionParams
		}
	} else {
		var params struct {
			mobileAskRef
			Answers map[string][]string `json:"answers"`
		}
		if readMobileParams(raw, &params) != nil || params.Answers == nil {
			return nil, errMobileQuestionParams
		}
		ref, values = params.mobileAskRef, params.Answers
	}
	active := b.active
	if active == nil || active.SessionID != ref.SessionID || active.questions == nil || active.questions.replay {
		return nil, errMobileQuestionMissing
	}
	index := slices.IndexFunc(active.questions.cards, func(card mobileQuestionCard) bool { return card.id == ref.AskID })
	if index < 0 {
		return nil, errMobileQuestionMissing
	}
	card := active.questions.cards[index]
	params := struct {
		v4MobileTarget
		RequestID string                   `json:"requestId"`
		CallID    string                   `json:"callId"`
		Answers   []v4MobileQuestionAnswer `json:"answers,omitempty"`
		Declined  bool                     `json:"declined,omitempty"`
	}{v4MobileTarget: active.v4MobileTarget, RequestID: card.requestID, CallID: card.callID, Declined: declined}
	if !declined {
		answers, err := card.answers(values)
		if err != nil {
			return nil, err
		}
		params.Answers = answers
	}
	if b.inputAuthorize(ctx) != nil {
		return nil, errMobileControlDenied
	}
	if err := b.call(ctx, mobileQuestionRespond, params, &struct{}{}); err != nil {
		var native *mobileBackendError
		if errors.As(err, &native) && native.Data.Kind == "question_not_pending" {
			return nil, errMobileQuestionMissing
		}
		return nil, errMobileQuestionUnknown
	}
	return struct {
		OK bool `json:"ok"`
	}{true}, nil
}
