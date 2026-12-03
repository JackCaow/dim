package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

func TestMobileModelSelectionUsesTheOriginalBranchAndConfirmsAdoption(t *testing.T) {
	const selected = `{"sessionId":"s","branchId":"real-branch","providerId":"catalog","modelId":"m"}`
	const adopted = `{"model":{"providerId":"route","modelId":"m"},"outcome":"adopted"}`
	const unchanged = `{"model":{"providerId":"route","modelId":"m"},"outcome":"unchanged"}`
	const current = `{"branchId":"real-branch","through":42,"configuration":{"model":{"providerId":"route","modelId":"m"},"catalogProviderId":"catalog"}}`
	for _, test := range []struct {
		name, params, update, read string
		err                        error
	}{
		{name: "adopted route", params: selected, update: adopted, read: current},
		{name: "unchanged", params: selected, update: unchanged, read: current},
		{name: "same model name now belongs to another provider", params: selected, update: adopted,
			read: `{"branchId":"real-branch","through":43,"configuration":{"model":{"providerId":"other","modelId":"m"}}}`, err: errMobileModelChanged},
		{name: "owner reports superseded", params: selected,
			update: `{"code":-32000,"data":{"appError":"configuration_superseded"}}`, err: errMobileModelChanged},
		{name: "lost update reply", params: selected, err: errMobileModelUnknown},
		{name: "stale subscription", params: `{"sessionId":"s","branchId":"past-branch","providerId":"catalog","modelId":"m"}`, err: errMobileControlTarget},
		{name: "revoked", params: selected, err: errMobileControlDenied},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := make(chan string, 4)
			b := inputTestBusiness(t, mobileInputStore{}, func(request mobileInputTestRequest) string {
				calls <- request.Method
				switch request.Method {
				case mobileNativeModelUpdate:
					if string(request.Params) != selected {
						t.Errorf("model update changed the original target: %s", request.Params)
					}
					return test.update
				case mobileNativeModelGet:
					if string(request.Params) != `{"sessionId":"s","branchId":"real-branch"}` {
						t.Errorf("model confirmation changed the original target: %s", request.Params)
					}
					return test.read
				default:
					t.Errorf("unexpected request: %+v", request)
					return ""
				}
			})
			if test.err == errMobileControlDenied {
				b.inputAuthorize = func(context.Context) error { return errors.New("revoked") }
			}
			result, err := b.setModel(t.Context(), json.RawMessage(test.params))
			if err != test.err || (result != nil) != (test.err == nil) {
				t.Fatalf("selection result: %v, %v", result, err)
			}
			var got, want []string
			if test.err != errMobileControlTarget && test.err != errMobileControlDenied {
				want = append(want, mobileNativeModelUpdate)
			}
			if test.read != "" {
				want = append(want, mobileNativeModelGet)
			}
			for len(calls) != 0 {
				got = append(got, <-calls)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("App Server calls = %v, want %v", got, want)
			}
		})
	}
}

func TestMobileContextUsageUsesTheModelAtTheUsageCutoff(t *testing.T) {
	const known = `{"through":29,"contextWindow":1e4,"estimatedInputTokens":75.0}`
	const model = `{"branchId":"real-branch","through":29,"configuration":{"model":{"providerId":"route","modelId":"m"},"catalogProviderId":"catalog"}}`
	const estimate = `{"sessionId":"s","snapshot":{"providerId":"catalog","modelId":"m","usedTokens":75,"contextWindowTokens":10000,"estimated":true}}`
	const empty = `{"sessionId":"s"}`
	for _, test := range []struct {
		name, usage, read, want string
		policy                  *accountIOSEligibility
	}{
		{"exact integers", known, model, estimate, nil},
		{"restricted eligible catalog identity", known, model, estimate, &accountIOSEligibility{ProviderID: "catalog", AllowedModels: []string{"m"}}},
		{"restricted unentitled catalog identity", known, model, empty, &accountIOSEligibility{ProviderID: "route", AllowedModels: []string{"m"}}},
		{"same branch but different cutoff", known, `{"branchId":"real-branch","through":30,"configuration":{"model":{"providerId":"else","modelId":"m"}}}`, empty, nil},
		{"same cutoff on a different branch", known, `{"branchId":"different","through":29,"configuration":{"model":{"providerId":"else","modelId":"m"}}}`, empty, nil},
		{"missing adopted configuration", known, `{"branchId":"real-branch","through":29,"configuration":null}`, empty, nil},
		{"fraction which would round to an integer", `{"through":29,"contextWindow":10000,"estimatedInputTokens":75.0000000000000001}`, "", empty, nil},
		{"unsafe integer", `{"through":29,"contextWindow":1e16,"estimatedInputTokens":0}`, "", empty, nil},
		{"zero context window", `{"through":29,"contextWindow":0,"estimatedInputTokens":0}`, "", empty, nil},
		{"no usage yet", `{"code":-32000,"data":{"appError":"context_usage_unavailable"}}`, "", empty, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := inputTestBusiness(t, mobileInputStore{}, func(request mobileInputTestRequest) string {
				switch request.Method {
				case mobileNativeContextUsage:
					if string(request.Params) != `{"sessionId":"s","branchId":"real-branch"}` {
						t.Errorf("usage changed the subscription target: %s", request.Params)
					}
					return test.usage
				case mobileNativeModelGet:
					if test.read == "" {
						t.Error("called model.get for unavailable usage")
						return ""
					}
					if string(request.Params) != `{"sessionId":"s","branchId":"real-branch","through":29}` {
						t.Errorf("model read drifted from usage: %s", request.Params)
					}
					return test.read
				default:
					t.Errorf("unexpected request: %+v", request)
					return ""
				}
			})
			b.eligibility = test.policy
			result, err := b.contextUsage(t.Context(), json.RawMessage(`{"sessionId":"s"}`))
			wire, marshalErr := json.Marshal(result)
			if err != nil || marshalErr != nil || string(wire) != test.want {
				t.Fatalf("usage emitted %s, want %s: %v, %v", wire, test.want, err, marshalErr)
			}
		})
	}
}
