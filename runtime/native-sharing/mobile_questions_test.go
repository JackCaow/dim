package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestMobileQuestionsResumeAtTheirOwnCutoffAndAnswerTheOriginalCall(t *testing.T) {
	const input = `{"questions":[{"question":"Which database?","options":[{"label":"SQLite","description":"local"},{"label":"PostgreSQL"}],"multiSelect":true},{"id":"other","header":"Run","question":"Continue?","options":[{"label":"Yes"},{"label":"No"}],"allowCustom":false}]}`
	const tool = `{"id":"c1","name":"ask_user","input":` + input + `}`
	const cursor = `{"binding":"fixed","keys":[]}`
	const id = `["s","real-branch","ask","r2","c1"]`
	const laterID = `["s","real-branch","ask","r3","c1"]`
	var pages, responses atomic.Int32
	store := newMobileInputStore(t.TempDir(), accountTicket{Generation: "g"})
	b := inputTestBusiness(t, store, func(request mobileInputTestRequest) string {
		switch request.Method {
		case "session.methods":
			if string(request.Params) != `{"sessionId":"s"}` {
				t.Errorf("question capabilities read for wrong session: %s", request.Params)
			}
			return `{"methods":[{"name":"session.question.pending","mutating":false},{"name":"session.question.respond","mutating":true}]}`
		case "session.question.pending":
			if pages.Add(1) == 1 {
				if string(request.Params) != `{"sessionId":"s","branchId":"real-branch"}` {
					t.Errorf("first question page lost scope: %s", request.Params)
				}
				return `{"branchId":"real-branch","through":30,"batches":[{"eventId":"old","sequence":10,"requestId":"r1","calls":[` + tool + `]}],"next":` + cursor + `}`
			}
			if string(request.Params) != `{"sessionId":"s","branchId":"real-branch","through":30,"after":`+cursor+`}` {
				t.Errorf("question inventory continued at another cut: %s", request.Params)
			}
			return `{"branchId":"real-branch","through":30,"batches":[{"eventId":"open","sequence":20,"requestId":"r2","calls":[` + tool + `]}],"next":null}`
		case "session.question.respond":
			switch responses.Add(1) {
			case 1:
				if string(request.Params) != `{"sessionId":"s","branchId":"real-branch","requestId":"r2","callId":"c1","answers":[{"questionId":"1","selected":["SQLite"],"custom":"Other"},{"questionId":"other","selected":["Yes"]}]}` {
					t.Errorf("answer changed original target or choice: %s", request.Params)
				}
				return `{"code":-32000,"data":{"appError":"question_not_pending"}}`
			case 2:
				if string(request.Params) != `{"sessionId":"s","branchId":"real-branch","requestId":"r3","callId":"c1","declined":true}` {
					t.Errorf("explicit decline did not target the later question: %s", request.Params)
				}
				return `{}`
			}
		}
		t.Errorf("unexpected native request: %s %s", request.Method, request.Params)
		return ""
	})
	b.features.questions = true
	target := b.active.v4MobileTarget
	state, err := b.readQuestions(t.Context(), target, 27)
	if err != nil || state == nil || state.through != 30 || len(state.cards) != 2 || pages.Load() != 2 {
		t.Fatalf("failed to read pinned question pages: %+v, %v", state, err)
	}
	b.active.questions = state
	cutoff := uint64(27)
	b.active.history.through, b.active.lastSequence = &cutoff, cutoff
	var call v4MobileCall
	if err := json.Unmarshal([]byte(tool), &call); err != nil {
		t.Fatal(err)
	}
	for batch, request := range map[string]string{"old": "r1", "open": "r2"} {
		if err := b.active.toolFacts(v4MobileFact{ID: batch, Kind: "tool_calls", RequestID: request, Dispatched: true, Calls: []v4MobileCall{call}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	var received []mobileNotification
	send := func(notice mobileNotification) error { received = append(received, notice); return nil }
	buffer := func(event string) {
		t.Helper()
		params := json.RawMessage(`{"sessionId":"s","branchId":"real-branch","event":` + event + `}`)
		if err := b.bufferNotice(mobileBackendMessage{Method: "session.mobile.event", Params: params}); err != nil {
			t.Fatal(err)
		}
	}
	flush := func() {
		t.Helper()
		if err := b.flushNotices(send); err != nil {
			t.Fatal(err)
		}
	}
	buffer(`{"id":"old-end","sequence":31,"createAt":120,"kind":"tool_results","requestId":"r1","callEventId":"old","results":[{"callId":"c1","content":"done"}]}`)
	flush()
	if len(received) != 1 || received[0].Method != "event/ask:requested" {
		t.Fatalf("already settled question flashed or leaked a tool card: %+v", received)
	}
	var card struct {
		mobileAskRef
		Questions []mobileQuestion `json:"questions"`
	}
	wire, _ := json.Marshal(received[0].Params)
	if err := json.Unmarshal(wire, &card); err != nil || card.AskID != id || card.SessionID != "s" || len(card.Questions) != 2 ||
		card.Questions[0].ID != "1" || !card.Questions[0].AllowCustom || card.Questions[1].AllowCustom || card.Questions[0].Options[0].Description != "local" {
		t.Fatalf("wrong question prompt: %s (%v)", wire, err)
	}
	answer := func(session, ask, choices string) mobileResponse {
		return callMobileControl(t, b, "ask_response", fmt.Sprintf(`{"sessionId":%q,"askId":%q,"answers":%s}`, session, ask, choices))
	}
	for _, choices := range []string{
		`{"1":["SQLite","SQLite"],"other":["Yes"]}`,
		`{"1":["Custom 1","Custom 2"],"other":["Yes"]}`,
		`{"1":["SQLite"],"other":["Yes","No"]}`,
		`{"1":["SQLite"],"other":["Custom"]}`,
		`{"1":["SQLite"],"foreign":["Yes"]}`,
	} {
		if reject := answer("s", id, choices); reject.Result != nil || reject.Error == nil || reject.Error.Code != -32602 {
			t.Fatalf("invalid choices reached native reply path: %s %+v", choices, reject)
		}
	}
	const valid = `{"1":["SQLite","Other"],"other":["Yes"]}`
	if reject := answer("other", id, valid); reject.Result != nil || reject.Error == nil {
		t.Fatalf("wrong session could answer the question: %+v", reject)
	}
	b.inputAuthorize = func(context.Context) error { return errors.New("revoked") }
	if reject := answer("s", id, valid); reject.Error == nil || reject.Error.Message != errMobileControlDenied.Error() || responses.Load() != 0 {
		t.Fatalf("revoked authorization dispatched an answer: %+v", reject)
	}
	b.inputAuthorize = func(context.Context) error { return nil }
	if lostRace := answer("s", id, valid); lostRace.Result != nil || lostRace.Error == nil || len(received) != 1 || len(state.cards) != 1 || responses.Load() != 1 {
		t.Fatalf("a lost reply race falsely settled the card: %+v", lostRace)
	}
	buffer(`{"id":"tool-returned","sequence":32,"createAt":121,"kind":"tool_completed","requestId":"r2","callEventId":"open","result":{"callId":"c1","content":"done"}}`)
	flush()
	if len(received) != 1 || len(state.cards) != 1 {
		t.Fatalf("a per-tool completion retired the question before its batch result: %+v", received)
	}
	buffer(`{"id":"open-end","sequence":33,"createAt":122,"kind":"tool_results","requestId":"r2","callEventId":"open","results":[{"callId":"c1","content":"done"}]}`)
	buffer(`{"id":"later","sequence":34,"createAt":123,"kind":"tool_calls","requestId":"r3","dispatched":true,"calls":[` + tool + `]}`)
	flush()
	if len(received) != 3 || received[1].Method != "event/ask:cancelled" || received[1].Params != (mobileAskRef{"s", id}) || received[2].Method != "event/ask:requested" {
		t.Fatalf("terminal crossed its batch or reused call id: %+v", received)
	}
	decline := callMobileControl(t, b, "ask_cancel", fmt.Sprintf(`{"sessionId":"s","askId":%q}`, laterID))
	result, _ := json.Marshal(decline.Result)
	if decline.Error != nil || string(result) != `{"ok":true}` || responses.Load() != 2 || len(received) != 3 {
		t.Fatalf("decline did not wait for a native terminal: %+v", decline)
	}
}

func TestMobileQuestionInventoryRejectsAMovingCutoff(t *testing.T) {
	var pages atomic.Int32
	b := inputTestBusiness(t, newMobileInputStore(t.TempDir(), accountTicket{}), func(request mobileInputTestRequest) string {
		if request.Method == "session.methods" {
			return `{"methods":[{"name":"session.question.pending"},{"name":"session.question.respond","mutating":true}]}`
		}
		if pages.Add(1) == 1 {
			return `{"branchId":"real-branch","through":30,"batches":[{"eventId":"a","sequence":19,"requestId":"r1","calls":[{"id":"c1","name":"ask_user","input":{"questions":[{"question":"Choose?","options":[{"label":"Yes"},{"label":"No"}]}]}}]}],"next":{"binding":"first","keys":[]}}`
		}
		return `{"branchId":"real-branch","through":31,"batches":[],"next":null}`
	})
	got, err := b.readQuestions(t.Context(), b.active.v4MobileTarget, 28)
	if got != nil || !errors.Is(err, errMobileQuestionInventory) || pages.Load() != 2 {
		t.Fatalf("a partial, moving inventory was published: %+v, %v", got, err)
	}
}

func TestMobileChildQuestionNoticesShareTheInventoryWithoutEnteringChat(t *testing.T) {
	target := v4MobileTarget{"session", "branch"}
	chatHead := uint64(20)
	active := &mobileSubscription{
		v4MobileTarget: target,
		history:        mobileHistoryCursor{through: &chatHead},
		lastSequence:   chatHead,
		questions:      &mobileQuestionState{through: 30, replay: true},
	}
	b := &mobileBusiness{active: active}
	const input = `{"questions":[{"question":"Pick a label","options":[{"label":"A"},{"label":"B"}]}]}`
	const old = `["session","branch","ask","old-request","same-call"]`
	const next = `["session","branch","ask","new-request","same-call"]`
	const tool = `{"id":"same-call","name":"ask_user","input":` + input + `}`
	push := func(params string) {
		t.Helper()
		if err := b.bufferNotice(mobileBackendMessage{Method: "session.mobile.question", Params: json.RawMessage(params)}); err != nil {
			t.Fatal(err)
		}
	}
	const settled = `{"sessionId":"session","branchId":"branch","sequence":31,"kind":"settled","eventId":"child-end","requestId":"old-request","callEventId":"child-old"}`
	push(settled)
	if len(b.notices) != 0 {
		t.Fatal("a legacy connection buffered a private question notice")
	}
	b.features.questions = true
	if err := active.questions.add(target, "child-old", "old-request", v4MobileCall{"same-call", "ask_user", json.RawMessage(input)}); err != nil {
		t.Fatal(err)
	}
	push(settled)
	push(`{"sessionId":"session","branchId":"branch","sequence":32,"kind":"requested","eventId":"child-new","requestId":"new-request","calls":[` + tool + `]}`)
	var phone []mobileNotification
	flush := func() {
		t.Helper()
		if err := b.flushNotices(func(notice mobileNotification) error { phone = append(phone, notice); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	flush()
	if len(phone) != 1 || phone[0].Method != "event/ask:requested" || len(active.questions.cards) != 1 || active.questions.cards[0].id != next {
		t.Fatalf("child batch handoff re-opened %s or suppressed %s: %+v", old, next, phone)
	}
	push(`{"sessionId":"session","branchId":"other","sequence":40,"kind":"settled","eventId":"other-end","requestId":"new-request","callEventId":"child-new"}`)
	push(`{"sessionId":"session","branchId":"branch","sequence":33,"kind":"settled","eventId":"child-end-2","requestId":"old-request","callEventId":"child-old"}`)
	flush()
	if len(phone) != 1 || len(active.questions.cards) != 1 {
		t.Fatalf("a mismatched terminal settled the new question: %+v", phone)
	}
	push(`{"sessionId":"session","branchId":"branch","sequence":34,"kind":"settled","eventId":"child-end-3","requestId":"new-request","callEventId":"child-new"}`)
	flush()
	if len(phone) != 2 || phone[1].Method != "event/ask:cancelled" || phone[1].Params != (mobileAskRef{"session", next}) || len(active.questions.cards) != 0 ||
		active.lastSequence != chatHead || len(active.tools) != 0 || active.questions.through != 34 {
		t.Fatalf("child settlement did not stay in the question stream: %+v", phone)
	}
}
