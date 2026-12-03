package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
)

type mobileInputPhase string

const (
	inputCreating          mobileInputPhase = "creating"
	inputCreated           mobileInputPhase = "created"
	inputSubmitting        mobileInputPhase = "submitting"
	inputAccepted          mobileInputPhase = "accepted"
	inputExecutionRejected mobileInputPhase = "executionRejected"
	inputNotWritten        mobileInputPhase = "notWritten"
)

type mobileInputRecord struct {
	Intent   string            `json:"intent"`
	ID       string            `json:"clientMessageId"`
	Steer    bool              `json:"steer,omitempty"`
	NativeID uuid.UUID         `json:"submissionId"`
	Original mobileInputTarget `json:"originalTarget"`
	Phase    mobileInputPhase  `json:"phase"`
	Target   v4MobileTarget    `json:"nativeTarget"`
	Event    string            `json:"inputEventId,omitempty"`
	Reason   string            `json:"reason,omitempty"`
}

type mobileInputStore struct {
	dir   string
	scope string
}

var errMobileInputConflict = errors.New("the operation ID already belongs to a different input")

func newMobileInputStore(dir string, ticket accountTicket) mobileInputStore {
	return mobileInputStore{dir: dir, scope: mobileTicketScope(ticket)}
}

func mobileTicketScope(ticket accountTicket) string {
	identity := []string{
		ticket.AccountID, ticket.ComputerID, ticket.ClientDeviceID, ticket.AuthorizedClientID, ticket.Generation,
	}
	if policy := ticket.ClientPolicy; policy != nil {
		identity = append(identity, policy.Name, policy.Issuer, policy.Subject)
	}
	scope, _ := json.Marshal(identity)
	sum := sha256.Sum256(scope)
	return hex.EncodeToString(sum[:])
}

func (s mobileInputStore) nativeID(id uuid.UUID) uuid.UUID {
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(s.scope+id.String()), 8)
}

func (s mobileInputStore) operationID(text string, steer bool) (uuid.UUID, error) {
	if steer && !validMobileSteerID(text) {
		return uuid.Nil, errMobileInputParams
	}
	id, err := mobileClientUUID(text)
	if err == nil {
		return s.nativeID(id), nil
	}
	if !steer {
		return uuid.Nil, err
	}
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(s.scope+"\x00steer\x00"+text), 8), nil
}

func (s mobileInputStore) path(id uuid.UUID) string {
	return filepath.Join(s.dir, "rcp-input-v1-"+s.scope+"-"+id.String()+".json")
}

func (s mobileInputStore) find(id uuid.UUID) (mobileInputRecord, error) {
	var record mobileInputRecord
	if err := load(s.path(id), &record); err != nil {
		return record, err
	}
	operationID, err := s.operationID(record.ID, record.Steer)
	if err != nil || record.NativeID != id || operationID != id || record.Intent == "" {
		return mobileInputRecord{}, errors.New("invalid saved mobile input")
	}
	return record, nil
}

func (s mobileInputStore) save(record mobileInputRecord) error {
	return writeJSON(s.path(record.NativeID), record, replaceDurably)
}

func (s mobileInputStore) projectedID(id string, target v4MobileTarget) string {
	native, err := uuid.Parse(id)
	if err != nil || native.Version() != 8 {
		return id
	}
	record, err := s.find(native)
	if err != nil || record.Target != target ||
		record.Phase != inputSubmitting && record.Phase != inputAccepted {
		return id
	}
	return record.ID
}

func (s mobileInputStore) claim(ctx context.Context, next mobileInputRecord) (mobileInputRecord, bool, error) {
	lock := flock.New(filepath.Join(s.dir, "rcp-input-v1.lock"))
	ok, err := lock.TryLockContext(ctx, 20*time.Millisecond)
	if err != nil {
		return mobileInputRecord{}, false, err
	}
	if !ok {
		return mobileInputRecord{}, false, errors.New("mobile input store is busy")
	}
	defer lock.Unlock()
	prior, err := s.find(next.NativeID)
	if err == nil {
		if prior.Intent != next.Intent {
			return prior, false, errMobileInputConflict
		}
		if prior.Phase != inputNotWritten {
			return prior, false, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return mobileInputRecord{}, false, err
	}
	if err := s.save(next); err != nil {
		return mobileInputRecord{}, false, err
	}
	return next, true, nil
}
