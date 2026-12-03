package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
)

const (
	mobileAttachmentMaxBytes      = 16 << 20
	mobileAttachmentIdle          = 15 * time.Minute
	mobileAttachmentSweepInterval = time.Minute
	mobileAttachmentPrefix        = "rcp-attachment-v1-"
)

var (
	errMobileAttachmentParams   = errors.New("Invalid attachment chunk or target.")
	errMobileAttachmentConflict = errors.New("The attachment slot belongs to another file or target.")
	errMobileAttachmentPending  = errors.New("The attachment import is pending confirmation.")
	errMobileAttachmentStore    = errors.New("The attachment could not be staged or read.")
)

type mobileAttachmentExpired struct{ NextOffset int64 }

func (mobileAttachmentExpired) Error() string { return "The attachment staging bytes expired." }

type mobileAttachmentSlot struct {
	Operation uuid.UUID             `json:"operation"`
	Index     uint64                `json:"index"`
	Target    mobileInputTarget     `json:"target"`
	Ref       mobileInputAttachment `json:"ref"`
	Digest    string                `json:"digest"`
}

type mobileAttachmentRecord struct {
	Slot      mobileAttachmentSlot  `json:"slot"`
	Offset    int64                 `json:"offset"`
	Staged    bool                  `json:"staged"`
	Importing *v4MobileTarget       `json:"importing,omitempty"`
	Imported  *mobileNativeFile     `json:"imported,omitempty"`
	Final     *mobileAttachmentTail `json:"finalChunk,omitempty"`
	Released  bool                  `json:"stagingReleased,omitempty"`
}

type mobileAttachmentTail struct {
	Offset int64  `json:"offset"`
	Digest string `json:"digest"`
}

type mobileAttachmentStore struct {
	dir string
}

func mobileAttachmentID(operation uuid.UUID, index uint64) string {
	return uuid.NewHash(sha256.New(), operation, []byte("mobile-attachment:"+strconv.FormatUint(index, 10)), 8).String()
}

func (s mobileAttachmentStore) path(id, extension string) string {
	return filepath.Join(s.dir, mobileAttachmentPrefix+id+extension)
}

func (s mobileAttachmentStore) lock(ctx context.Context, id string) (func(), error) {
	lock := flock.New(s.path(id, ".lock"))
	ok, err := lock.TryLockContext(ctx, 20*time.Millisecond)
	if err != nil || !ok {
		return nil, errMobileAttachmentStore
	}
	return func() { _ = lock.Unlock() }, nil
}

func (s mobileAttachmentStore) read(id string) (mobileAttachmentRecord, error) {
	var record mobileAttachmentRecord
	err := load(s.path(id, ".json"), &record)
	if err == nil && (record.Slot.Ref.ID != id || mobileAttachmentID(record.Slot.Operation, record.Slot.Index) != id ||
		record.Offset < 0 || uint64(record.Offset) > record.Slot.Ref.Size || record.Slot.Ref.Size > mobileAttachmentMaxBytes ||
		(record.Staged && uint64(record.Offset) != record.Slot.Ref.Size) ||
		(record.Importing != nil && !record.Staged) || (record.Imported != nil && record.Importing == nil) ||
		(record.Final != nil && (!record.Staged || record.Final.Offset < 0 || record.Final.Offset > record.Offset ||
			!mobileAttachmentDigest.MatchString(record.Final.Digest))) ||
		(record.Released && record.Imported != nil && record.Final == nil) ||
		(record.Released && record.Importing == nil && (record.Offset != 0 || record.Staged))) {
		return mobileAttachmentRecord{}, errMobileAttachmentStore
	}
	return record, err
}

func (s mobileAttachmentStore) save(record mobileAttachmentRecord) error {
	if err := writeJSON(s.path(record.Slot.Ref.ID, ".json"), record, replaceDurably); err != nil {
		return errMobileAttachmentStore
	}
	return nil
}

func (s mobileAttachmentStore) stage(ctx context.Context, slot mobileAttachmentSlot, offset int64, chunk []byte, eof bool) (mobileAttachmentRecord, error) {
	unlock, err := s.lock(ctx, slot.Ref.ID)
	if err != nil {
		return mobileAttachmentRecord{}, err
	}
	defer unlock()
	record, err := s.read(slot.Ref.ID)
	switch {
	case errors.Is(err, os.ErrNotExist):
		record.Slot = slot
		if offset != 0 {
			return record, errMobileAttachmentParams
		}
	case err != nil:
		return record, errMobileAttachmentStore
	case record.Slot != slot:
		return record, errMobileAttachmentConflict
	}
	end := offset + int64(len(chunk))
	if record.Released {
		if record.Importing != nil {
			if record.Imported == nil {
				return record, errMobileAttachmentPending
			}
			replay := mobileAttachmentExpired{NextOffset: record.Final.Offset}
			if !eof || end != record.Offset {
				return record, replay
			}
			digest := mobileAttachmentChunkDigest(chunk)
			switch {
			case offset == 0 && digest == slot.Digest:
				return record, nil
			case offset == record.Final.Offset && digest == record.Final.Digest:
				return record, nil
			case offset == 0 || offset == record.Final.Offset:
				return record, errMobileAttachmentConflict
			default:
				return record, replay
			}
		}
		if offset != 0 {
			return record, mobileAttachmentExpired{}
		}
		record.Released = false
	}
	if offset > record.Offset || (offset < record.Offset && end > record.Offset) {
		return record, errMobileAttachmentParams
	}
	file, err := os.OpenFile(s.path(slot.Ref.ID, ".bin"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return record, errMobileAttachmentStore
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < record.Offset {
		return record, errMobileAttachmentStore
	}
	if offset < record.Offset {
		saved := make([]byte, len(chunk))
		if _, err := file.ReadAt(saved, offset); err != nil || !bytes.Equal(saved, chunk) {
			return record, errMobileAttachmentConflict
		}
		if !eof {
			return record, nil
		}
	}
	if record.Staged {
		if eof && record.Final == nil {
			record.Final = &mobileAttachmentTail{offset, mobileAttachmentChunkDigest(chunk)}
			return record, s.save(record)
		}
		return record, nil
	}
	if offset == record.Offset {
		if err := file.Truncate(record.Offset); err != nil {
			return record, errMobileAttachmentStore
		}
		if _, err := file.WriteAt(chunk, offset); err != nil || file.Sync() != nil {
			return record, errMobileAttachmentStore
		}
		record.Offset = end
	}
	if eof {
		digest := sha256.New()
		if _, err := io.Copy(digest, io.NewSectionReader(file, 0, int64(slot.Ref.Size))); err != nil {
			return record, errMobileAttachmentStore
		}
		if "sha256:"+hex.EncodeToString(digest.Sum(nil)) != slot.Digest {
			return record, errMobileAttachmentConflict
		}
		record.Staged = true
		record.Final = &mobileAttachmentTail{offset, mobileAttachmentChunkDigest(chunk)}
	}
	return record, s.save(record)
}

func mobileAttachmentChunkDigest(chunk []byte) string {
	digest := sha256.Sum256(chunk)
	return "sha256:" + hex.EncodeToString(digest[:])
}

func (s mobileAttachmentStore) importFile(ctx context.Context, id string, target v4MobileTarget, upload mobileFileImport, authorize func(context.Context) error) (mobileNativeFile, error) {
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return mobileNativeFile{}, err
	}
	record, err := s.read(id)
	switch {
	case err != nil || !record.Staged:
		unlock()
		return mobileNativeFile{}, errMobileAttachmentStore
	case record.Importing != nil && *record.Importing != target:
		unlock()
		return mobileNativeFile{}, errMobileAttachmentConflict
	case record.Imported != nil:
		unlock()
		return *record.Imported, nil
	case record.Importing != nil:
		unlock()
		return mobileNativeFile{}, errMobileAttachmentPending
	}
	body, err := os.Open(s.path(id, ".bin"))
	if err != nil {
		unlock()
		return mobileNativeFile{}, errMobileAttachmentStore
	}
	defer body.Close()
	record.Importing = &target
	if err := s.save(record); err != nil {
		unlock()
		return mobileNativeFile{}, err
	}
	unlock()
	ref := record.Slot.Ref
	image := mobileAttachmentIsImage(ref.MediaType)
	receipt, dispatched, err := upload(ctx, mobileNativeUploadHeader{target.SessionID, ref.Name, int64(ref.Size), image}, body, authorize)
	if err != nil && dispatched {
		return mobileNativeFile{}, errMobileAttachmentPending
	}
	// Record a settled result even when the phone disconnected while the native owner replied.
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), mobileBusinessWait)
	defer cancel()
	unlock, saveErr := s.lock(settle, id)
	if saveErr != nil {
		return mobileNativeFile{}, errMobileAttachmentPending
	}
	defer unlock()
	if err == nil {
		record.Imported = &receipt
	} else {
		record.Importing = nil
	}
	if s.save(record) != nil {
		return mobileNativeFile{}, errMobileAttachmentPending
	}
	if err != nil {
		return mobileNativeFile{}, errMobileAttachmentStore
	}
	return receipt, nil
}
