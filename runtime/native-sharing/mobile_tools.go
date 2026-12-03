package main

import "encoding/json"

type v4MobileCall struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

type v4MobileToolResult struct {
	CallID     string          `json:"callId"`
	Content    json.RawMessage `json:"content"`
	Structured json.RawMessage `json:"structuredContent"`
	IsError    *bool           `json:"isError"`
}

func (result v4MobileToolResult) valid() bool {
	return result.CallID != "" && len(result.Content) != 0 &&
		(result.Content[0] == '"' || result.Content[0] == '[') &&
		(len(result.Structured) == 0 || result.Structured[0] == '{')
}

type mobileToolKey struct {
	dispatchID string
	requestID  string
	callID     string
}

type mobileToolProgress struct {
	call    v4MobileCall
	started bool
	ended   bool
}

type mobileToolNotice struct {
	SessionID string `json:"sessionId"`
	CallID    string `json:"callId"`
	Name      string `json:"toolName"`
	Input     string `json:"toolInput,omitempty"`
	Result    string `json:"result,omitempty"`
	Error     string `json:"error,omitempty"`
}

func mobileToolResultText(result v4MobileToolResult) string {
	if result.Content[0] == '"' {
		var text string
		_ = json.Unmarshal(result.Content, &text)
		if text != "" {
			return text
		}
	} else {
		var blocks []struct {
			Text string `json:"text"`
		}
		_ = json.Unmarshal(result.Content, &blocks)
		if len(blocks) == 1 && blocks[0].Text != "" {
			return blocks[0].Text
		}
		for _, block := range blocks {
			if block.Text != "" {
				return string(result.Content)
			}
		}
	}
	return string(result.Structured)
}

// Track dispatch and terminal facts by the original batch. A model-generated
// call alone does not mean a tool started. Both result paths may report the same call.
func (active *mobileSubscription) toolFacts(event v4MobileFact, send func(mobileNotification) error) error {
	switch event.Kind {
	case "turn_start":
		active.tools = nil
		active.toolBytes = 0
	case "tool_calls":
		if !event.Dispatched {
			return nil
		}
		if active.tools == nil {
			active.tools = make(map[mobileToolKey]mobileToolProgress)
		}
		if len(active.tools)+len(event.Calls) > mobileNoticeLimit || event.RequestID == "" {
			return errMobileHistoryIncomplete
		}
		for _, call := range event.Calls {
			if !call.valid() {
				return errMobileHistoryIncomplete
			}
			active.toolBytes += len(call.Input) + len(call.Name)
			if active.toolBytes > mobileHistoryBytes {
				return errMobileHistoryIncomplete
			}
			active.tools[mobileToolKey{event.ID, event.RequestID, call.ID}] = mobileToolProgress{call: call}
		}
	case "tool_start":
		key := mobileToolKey{event.CallEventID, event.RequestID, event.CallID}
		state, known := active.tools[key]
		if !known {
			return errMobileHistoryIncomplete
		}
		if state.started || state.ended {
			return nil
		}
		state.started = true
		input := state.call.Input
		active.toolBytes -= len(input)
		state.call.Input = nil
		active.tools[key] = state
		if send != nil && (active.questions == nil || state.call.Name != mobileQuestionTool) {
			return send(mobileNotification{"2.0", "event/tool:started", mobileToolNotice{
				SessionID: active.SessionID, CallID: mobileToolID(active.v4MobileTarget, event.RequestID, event.CallID),
				Name: state.call.Name, Input: string(input),
			}})
		}
	case "tool_completed", "tool_results":
		if event.CallEventID == "" && event.Kind == "tool_results" {
			// A result that was never dispatched still belongs to the transcript.
			return nil
		}
		results := event.Results
		if event.Kind == "tool_completed" && event.ToolResult != nil {
			results = []v4MobileToolResult{*event.ToolResult}
		}
		if len(results) == 0 {
			return errMobileHistoryIncomplete
		}
		for _, result := range results {
			key := mobileToolKey{event.CallEventID, event.RequestID, result.CallID}
			state, known := active.tools[key]
			if !known || !result.valid() {
				return errMobileHistoryIncomplete
			}
			if state.ended {
				continue
			}
			state.ended = true
			active.toolBytes -= len(state.call.Input)
			state.call.Input = nil
			active.tools[key] = state
			if send != nil && (active.questions == nil || state.call.Name != mobileQuestionTool) {
				method := "event/tool:completed"
				params := mobileToolNotice{SessionID: active.SessionID, CallID: mobileToolID(active.v4MobileTarget, event.RequestID, result.CallID), Name: state.call.Name}
				if result.IsError != nil && *result.IsError {
					method = "event/tool:failed"
					params.Error = mobileToolResultText(result)
				} else {
					params.Result = mobileToolResultText(result)
				}
				if err := send(mobileNotification{"2.0", method, params}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (call v4MobileCall) valid() bool {
	return call.ID != "" && call.Name != "" && len(call.Input) != 0 && call.Input[0] == '{'
}

func mobileToolID(target v4MobileTarget, requestID string, callID string) string {
	return mobileMessageID(target, "call", requestID, callID)
}
