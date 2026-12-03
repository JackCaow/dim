package main

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
)

const (
	mobileWorktreeGroupCapability = "worktree_group_read_v1"
	mobileCatalogMergeCapability  = "catalog_merge_v1"
	mobileWorktreeListMethod      = "worktree.list"
	mobileWorkspaceSnapshotPages  = 16
)

type mobileSessionWorktree struct {
	ParentWorkspaceRootHash string `json:"parentWorkspaceRootHash"`
	WorkspaceID             string `json:"workspaceId"`
	Branch                  string `json:"branch"`
}

type mobileWorktreeOrigin struct {
	source   string
	parent   string
	branch   string
	sessions []string
}

type mobileWorktreeIndex struct {
	byRoot map[string]mobileWorktreeOrigin
}

func (d *mobileDirectory) readWorktrees(ctx context.Context) (*mobileWorktreeIndex, error) {
	var result struct {
		Worktrees []struct {
			Root         string   `json:"root"`
			Source       string   `json:"sourceCwd"`
			Branch       string   `json:"branch"`
			Sessions     []string `json:"sessions"`
			Missing      *bool    `json:"missing"`
			GitMissing   *bool    `json:"gitMissing"`
			Unknown      *bool    `json:"unknown"`
			Unregistered *bool    `json:"unregistered"`
		} `json:"worktrees"`
	}
	if err := d.call(ctx, mobileWorktreeListMethod, struct{}{}, &result); err != nil {
		return nil, err
	}
	if result.Worktrees == nil {
		return nil, errMobileDirectoryIncomplete
	}
	index := &mobileWorktreeIndex{byRoot: make(map[string]mobileWorktreeOrigin)}
	for _, row := range result.Worktrees {
		if row.Source == "" || row.Branch == "" || len(row.Sessions) == 0 ||
			row.Missing == nil || *row.Missing || row.GitMissing == nil || *row.GitMissing ||
			row.Unknown == nil || *row.Unknown || row.Unregistered == nil || *row.Unregistered {
			continue
		}
		if !filepath.IsAbs(row.Root) || !filepath.IsAbs(row.Source) ||
			strings.ContainsRune(row.Root, 0) || strings.ContainsRune(row.Source, 0) || row.Root == row.Source {
			return nil, errMobileDirectoryIncomplete
		}
		if _, duplicate := index.byRoot[row.Root]; duplicate {
			return nil, errMobileDirectoryIncomplete
		}
		index.byRoot[row.Root] = mobileWorktreeOrigin{source: row.Source, branch: row.Branch, sessions: row.Sessions}
	}
	for root, origin := range index.byRoot {
		parent := origin.source
		for hops := 0; ; hops++ {
			ancestor, found := index.byRoot[parent]
			if !found {
				break
			}
			if hops >= len(index.byRoot) {
				return nil, errMobileDirectoryIncomplete
			}
			parent = ancestor.source
		}
		origin.parent = parent
		index.byRoot[root] = origin
	}
	return index, nil
}

func (d *mobileDirectory) worktreeView(ctx context.Context) (*mobileWorktreeIndex, error) {
	if !d.groupWorktrees || d.worktrees != nil {
		return d.worktrees, nil
	}
	index, err := d.readWorktrees(ctx)
	if err == nil {
		d.worktrees = index
	}
	return index, err
}

func (index *mobileWorktreeIndex) catalogDirectories(root string) v4CatalogCwds {
	directories := v4CatalogCwds{root}
	if index != nil {
		for path, tree := range index.byRoot {
			if tree.parent == root {
				directories = append(directories, path)
			}
		}
		slices.Sort(directories[1:])
	}
	return directories
}

func (d *mobileDirectory) groupedWorkspaceList(ctx context.Context, params mobileWorkspaceListParams, scope mobileCatalogScope, cursor mobileCatalogCursor, paged bool) (mobileWorkspaceList, error) {
	rows := cursor.workspaceRows
	if params.Cursor == "" {
		index, err := d.readWorktrees(ctx)
		if err != nil {
			return mobileWorkspaceList{}, err
		}
		var routes map[string]string
		rows, routes, err = d.groupedWorkspaceSnapshot(ctx, params, index)
		if err != nil {
			return mobileWorkspaceList{}, err
		}
		if len(rows) > scope.limit && !paged {
			return mobileWorkspaceList{}, errMobileDirectoryIncomplete
		}
		d.worktrees, d.workspace = index, routes
	}
	end := min(scope.limit, len(rows))
	output := mobileWorkspaceList{Workspaces: rows[:end]}
	if paged {
		hasMore := end < len(rows)
		output.HasMore = &hasMore
		output.NextCursor = d.mobileCursor(mobileCatalogCursor{
			scope: scope, worktrees: d.worktrees, workspaceRows: rows[end:],
		})
	}
	return output, nil
}

func (d *mobileDirectory) restoreAttachmentWorkspace(ctx context.Context, hash string) (string, error) {
	if cwd := d.workspace[hash]; cwd != "" {
		return cwd, nil
	}
	if !validMobileWorkspaceHash(hash) {
		return "", errMobileAttachmentParams
	}
	index, err := d.worktreeView(ctx)
	if err != nil {
		return "", err
	}
	if index == nil {
		index = &mobileWorktreeIndex{}
	}
	_, routes, err := d.groupedWorkspaceSnapshot(ctx, mobileWorkspaceListParams{}, index)
	if err != nil {
		return "", err
	}
	cwd := routes[hash]
	if cwd == "" {
		return "", errMobileAttachmentParams
	}
	if d.workspace == nil {
		d.workspace = make(map[string]string)
	}
	d.workspace[hash] = cwd
	return cwd, nil
}

func (d *mobileDirectory) groupedWorkspaceSnapshot(ctx context.Context, params mobileWorkspaceListParams, index *mobileWorktreeIndex) ([]mobileWorkspaceItem, map[string]string, error) {
	rows := []mobileWorkspaceItem{}
	routes := make(map[string]string)
	visibility := make(map[string]bool)
	seen := make(map[string]bool)
	window := mobileCatalogWindow{Limit: mobileCatalogLimit}
	for range mobileWorkspaceSnapshotPages {
		page, err := d.readWorkspaces(ctx, window)
		if err != nil {
			return nil, nil, err
		}
		for _, row := range page.Workspaces {
			if seen[row.Cwd] {
				return nil, nil, errMobileDirectoryIncomplete
			}
			seen[row.Cwd] = true
			actual, _ := mobileWorkspaceIdentity(row.Cwd)
			routes[actual] = row.Cwd
			root := row.Cwd
			if tree, found := index.byRoot[row.Cwd]; found {
				root = tree.parent
			}
			key, label := mobileWorkspaceIdentity(root)
			routes[key] = root
			hasNonACP, found := visibility[key]
			if !found {
				rows = append(rows, mobileWorkspaceItem{ID: key, RootHash: key, RootLabel: label})
			}
			visibility[key] = hasNonACP || *row.NonACPSessionCount > 0
		}
		if page.NextCursor == "" {
			visible := rows[:0]
			for _, row := range rows {
				hasNonACP := visibility[row.RootHash]
				if params.ExcludeACP && !hasNonACP {
					continue
				}
				if params.IncludeACPVisibility {
					row.ACPHidden = &hasNonACP
				}
				visible = append(visible, row)
			}
			return visible, routes, nil
		}
		window.Cursor = page.NextCursor
	}
	return nil, nil, errMobileDirectoryIncomplete
}
