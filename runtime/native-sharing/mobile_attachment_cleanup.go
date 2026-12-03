package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
)

func (s mobileAttachmentStore) reclaimWhileServing(ctx context.Context) {
	tick := time.NewTicker(mobileAttachmentSweepInterval)
	defer tick.Stop()
	for ctx.Err() == nil {
		s.reclaimIdle(ctx, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (s mobileAttachmentStore) reclaimIdle(ctx context.Context, now time.Time) {
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	cutoff := now.Add(-mobileAttachmentIdle)
	for _, file := range files {
		if ctx.Err() != nil {
			return
		}
		name, scoped := strings.CutPrefix(file.Name(), mobileAttachmentPrefix)
		id, binary := strings.CutSuffix(name, ".bin")
		if !scoped || !binary {
			continue
		}
		if parsed, err := uuid.Parse(id); err != nil || parsed.String() != id {
			continue
		}
		if info, err := file.Info(); err == nil && info.Mode().IsRegular() && !info.ModTime().After(cutoff) {
			s.releaseSpool(id, cutoff)
		}
	}
}

func (s mobileAttachmentStore) releaseSpool(id string, cutoff time.Time) {
	before, err := s.read(id)
	orphan := errors.Is(err, os.ErrNotExist)
	if err != nil && !orphan {
		return
	}
	if !orphan {
		operation := flock.New(s.path(before.Slot.Operation.String(), ".lock"))
		if locked, err := operation.TryLock(); err != nil || !locked {
			return
		}
		defer operation.Unlock()
	}
	slot := flock.New(s.path(id, ".lock"))
	if locked, err := slot.TryLock(); err != nil || !locked {
		return
	}
	defer slot.Unlock()
	body := s.path(id, ".bin")
	if info, err := os.Lstat(body); err != nil || !info.Mode().IsRegular() || info.ModTime().After(cutoff) {
		return
	}
	record, err := s.read(id)
	if orphan {
		if errors.Is(err, os.ErrNotExist) {
			_ = os.Remove(body)
		}
		return
	}
	if err != nil || record.Slot.Operation != before.Slot.Operation {
		return
	}
	if meta, err := os.Stat(s.path(id, ".json")); err != nil || meta.ModTime().After(cutoff) {
		return
	}
	if !record.Released {
		if record.Imported != nil && record.Final == nil {
			// Candidate records from before terminal hashes can learn one from a verified EOF replay.
			return
		}
		record.Released = true
		if record.Importing == nil {
			record.Offset, record.Staged, record.Final = 0, false, nil
		}
		if s.save(record) != nil {
			return
		}
	}
	_ = os.Remove(body)
}
