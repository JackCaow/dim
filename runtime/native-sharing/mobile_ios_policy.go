package main

import (
	"context"
	"errors"
	"slices"
)

const (
	iosNanoPolicy  = "ios_nano_v1"
	iosStorePolicy = "ios_store_v1"
)

var errIOSMobilePolicy = errors.New("the restricted iOS policy is unavailable for this connection")

type accountIOSPolicy struct {
	Name    string `json:"name"`
	Issuer  string `json:"issuer"`
	Subject string `json:"subject"`
}

type accountIOSEligibility struct {
	Owner         string           `json:"owner"`
	ProviderID    string           `json:"providerId"`
	ClientPolicy  accountIOSPolicy `json:"clientPolicy"`
	AllowedModels []string         `json:"allowedModels"`
}

type mobilePolicyCheck func(context.Context) (accountIOSEligibility, error)

func knownIOSPolicy(name string) bool {
	return name == iosNanoPolicy || name == iosStorePolicy
}

func readIOSMobileEligibility(ctx context.Context, dir, owner string, t accountTicket) (accountIOSEligibility, error) {
	request := struct {
		Owner       string `json:"owner"`
		Eligibility struct {
			AccountID    string           `json:"accountId"`
			ClientPolicy accountIOSPolicy `json:"clientPolicy"`
		} `json:"iosEligibility"`
	}{Owner: owner}
	request.Eligibility.AccountID = t.AccountID
	request.Eligibility.ClientPolicy = *t.ClientPolicy
	var result accountIOSEligibility
	check, cancel := context.WithTimeout(ctx, accountCheckTimeout)
	defer cancel()
	if err := callAccountOwner(check, dir, request, &result); err != nil {
		return accountIOSEligibility{}, errIOSMobilePolicy
	}
	if result.Owner != owner || result.ClientPolicy != *t.ClientPolicy || result.ProviderID != "dimcode-api-oauth" || len(result.AllowedModels) == 0 {
		return accountIOSEligibility{}, errIOSMobilePolicy
	}
	return result, nil
}

func (e accountIOSEligibility) allowsModel(provider, model string) bool {
	return e.ProviderID == provider && slices.Contains(e.AllowedModels, model)
}
