package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

const mobileModelQuery = "provider.models.query"

type mobileModelListParams struct {
	SessionID         string `json:"sessionId"`
	ProjectID         string `json:"projectId"`
	EndpointID        string `json:"endpointId"`
	WorkspaceRootHash string `json:"workspaceRootHash"`
	WorkspaceRoot     string `json:"workspaceRoot"`
	ExecutionTargetID string `json:"executionTargetId"`
	Refresh           bool   `json:"refresh"`
}

type mobileModelTarget struct {
	ProviderID string `json:"providerId"`
	ModelID    string `json:"modelId"`
}

type mobileModelQueryParams struct {
	SelectableOnly bool               `json:"selectableOnly"`
	Limit          int                `json:"limit"`
	After          *mobileModelTarget `json:"after,omitempty"`
}

type mobileModelPage struct {
	Models []struct {
		ProviderID   string `json:"providerId"`
		ProviderName string `json:"providerName"`
		Model        struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"model"`
	} `json:"models"`
	Next *mobileModelTarget `json:"next"`
}

type mobileModel struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type mobileModelProvider struct {
	ID              string        `json:"id"`
	Name            string        `json:"name"`
	Enabled         bool          `json:"enabled"`
	Status          string        `json:"status"`
	EnabledModelIDs []string      `json:"enabledModelIds"`
	Models          []mobileModel `json:"models"`
}

type mobileModelList struct {
	Providers []mobileModelProvider `json:"providers"`
	Selection *mobileModelTarget    `json:"selection,omitempty"`
}

var errMobileModelCatalog = errors.New("The model list is unavailable on this host.")

func (b *mobileBusiness) modelList(ctx context.Context, raw json.RawMessage) (mobileModelList, error) {
	var params mobileModelListParams
	if err := readMobileParams(raw, &params); err != nil {
		return mobileModelList{}, err
	}
	if params.EndpointID != "" && params.EndpointID != b.endpointID || params.WorkspaceRoot != "" || params.ExecutionTargetID != "" ||
		params.SessionID != "" && (b.active == nil || b.active.SessionID != params.SessionID) {
		return mobileModelList{}, errMobileDirectoryParams
	}
	readSelection := b.features.modelSelect && params.SessionID != ""
	if readSelection && b.inputAuthorize(ctx) != nil {
		return mobileModelList{}, errMobileControlDenied
	}
	workspace := params.WorkspaceRootHash
	if params.ProjectID != "" {
		project := strings.TrimPrefix(params.ProjectID, b.endpointID+":")
		if project == "" || workspace != "" && workspace != project {
			return mobileModelList{}, errMobileDirectoryParams
		}
		workspace = project
	}
	if workspace != "" && b.directory.workspace[workspace] == "" {
		if _, err := b.directory.workspaces(ctx, mobileCatalogWindow{Limit: mobileCatalogLimit}); err != nil {
			return mobileModelList{}, err
		}
		if b.directory.workspace[workspace] == "" {
			return mobileModelList{}, errMobileWorkspaceRefresh
		}
	}
	list := mobileModelList{Providers: []mobileModelProvider{}}
	query := mobileModelQueryParams{SelectableOnly: true, Limit: 128}
	positions := make(map[string]int)
	seen := make(map[mobileModelTarget]bool)
	for range 8 {
		var page mobileModelPage
		if err := b.call(ctx, mobileModelQuery, query, &page); err != nil {
			return mobileModelList{}, err
		}
		if page.Models == nil {
			return mobileModelList{}, errMobileModelCatalog
		}
		for _, row := range page.Models {
			key := mobileModelTarget{row.ProviderID, row.Model.ID}
			if strings.TrimSpace(key.ProviderID) == "" || strings.TrimSpace(key.ModelID) == "" ||
				strings.TrimSpace(row.ProviderName) == "" || strings.TrimSpace(row.Model.Name) == "" || seen[key] {
				return mobileModelList{}, errMobileModelCatalog
			}
			seen[key] = true
			if b.eligibility != nil && !b.eligibility.allowsModel(key.ProviderID, key.ModelID) {
				continue
			}
			index, found := positions[row.ProviderID]
			if !found {
				index = len(list.Providers)
				positions[row.ProviderID] = index
				list.Providers = append(list.Providers, mobileModelProvider{ID: row.ProviderID, Name: row.ProviderName, Enabled: true, Status: "connected"})
			}
			provider := &list.Providers[index]
			provider.EnabledModelIDs = append(provider.EnabledModelIDs, row.Model.ID)
			provider.Models = append(provider.Models, mobileModel(row.Model))
		}
		if page.Next == nil {
			if readSelection {
				read := v4MobileModelRead{v4MobileTarget: b.active.v4MobileTarget}
				var adopted v4MobileModelState
				if err := b.call(ctx, mobileNativeModelGet, read, &adopted); err != nil {
					return mobileModelList{}, errMobileModelCatalog
				}
				selection := adopted.modelFor(read)
				if selection.ProviderID != "" && selection.ModelID != "" {
					list.Selection = &selection
				}
			}
			return list, nil
		}
		if page.Next.ProviderID == "" || query.After != nil && *page.Next == *query.After {
			return mobileModelList{}, errMobileModelCatalog
		}
		query.After = page.Next
	}
	return mobileModelList{}, errMobileModelCatalog
}
