//go:generate mockgen -destination mock_spacestatus/mock_spacestatus.go github.com/anyproto/any-sync-coordinator/spacestatus SpaceStatus
package spacestatus

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/deletionlog"
)

const CName = "coordinator.spacestatus"

var log = logger.NewNamed(CName)

type StatusChange struct {
	DeletionPayloadType coordinatorproto.DeletionPayloadType
	DeletionPayload     []byte
	DeletionPayloadId   string
	Identity            crypto.PubKey
	// DeletionTimestamp is ignored when setting in ChangeStatus
	DeletionTimestamp int64
	// ToBeDeletedTimestamp is ignored when setting in ChangeStatus
	ToBeDeletedTimestamp int64
	Status               int
	PeerId               string
	SpaceId              string
	NetworkId            string
	// ByParentOwner tells that a deletion is made by the owner of the parent of the space
	ByParentOwner bool
}

type AccountInfo struct {
	Identity  crypto.PubKey
	PeerId    string
	NetworkId string
}

type AccountDeletion struct {
	DeletionPayload   []byte
	DeletionPayloadId string
	AccountInfo
}

type SpaceDeletion struct {
	DeletionPayload   []byte
	DeletionPayloadId string
	SpaceId           string
	DeletionPeriod    time.Duration
	// OwnerOfParent is the space the coordinator found the account to be the owner of. The owner of
	// a parent deletes its children as their owners do; it is ignored for any other space.
	OwnerOfParent string
	AccountInfo
}

const (
	SpaceStatusCreated = iota
	SpaceStatusDeletionPending
	SpaceStatusDeletionStarted
	SpaceStatusDeleted
)

type SpaceType int

const (
	SpaceTypePersonal SpaceType = iota
	SpaceTypeTech
	SpaceTypeRegular
	SpaceTypeChat
	SpaceTypeOneToOne
)

var (
	ErrStatusExists = errors.New("space status exists")
	// ErrChildTakesPlace is answered to a sign of a child that takes a place when its caller found it to
	// take none: the deletion of the child became final after the caller read its status. The caller
	// reads the status again and decides anew.
	ErrChildTakesPlace = errors.New("the sign of the child space takes a place")

	errRestoreNotLast = errors.New("the restore is not the last record of the deletion log")
)

const collName = "spaces"

// childLocksCollName names the collection with a document for each account that owns the parent of a
// child space. Every registration that takes a place of the account writes to its document.
const childLocksCollName = "childSpacesLock"

// ChildSpacesLimit returns the childSpacesLimit of an account
type ChildSpacesLimit func(ctx context.Context, identity string) (limit uint32, err error)

type configProvider interface {
	GetSpaceStatus() Config
}

type SpaceStatus interface {
	NewStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool) (err error)
	// NewChildStatus registers a space as NewStatus does, as a shareable child of parentSpaceId. A sign
	// that takes a place (see TakesChildPlace) needs a parent that passes CheckParent, room in the
	// childSpacesLimit of the parent's owner, which limit tells, and creatorChecked, the caller's check
	// of the creator against the parent, without which it answers ErrChildTakesPlace. A forced sign
	// that takes a child back from its deletion needs the parent only.
	NewChildStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool, parentSpaceId string, limit ChildSpacesLimit, creatorChecked bool) (err error)
	// ChangeStatus is deprecated, use only for backwards compatibility
	ChangeStatus(ctx context.Context, change StatusChange) (entry StatusEntry, err error)
	ChangeOwner(ctx context.Context, spaceId, newOwnerId string) (err error)
	SpaceDelete(ctx context.Context, payload SpaceDeletion) (toBeDeleted int64, err error)
	AccountDelete(ctx context.Context, payload AccountDeletion) (toBeDeleted int64, err error)
	AccountRevertDeletion(ctx context.Context, payload AccountInfo) (err error)
	Status(ctx context.Context, spaceId string) (entry StatusEntry, err error)
	StatusMany(ctx context.Context, spaceIds []string) (entries map[string]StatusEntry, err error)
	// Children returns the children of a space, each until its deletion is final
	Children(ctx context.Context, parentSpaceId string) (children []StatusEntry, err error)

	MakeShareable(ctx context.Context, spaceId string, spaceType SpaceType, limit uint32) (err error)
	MakeUnshareable(ctx context.Context, spaceId string) (err error)

	// RegisterSpaceRemoveHook registers fn to run inside the same transaction
	// that records a space's final deletion (StatusRemove) in the deletion log.
	// Call during component Init only.
	RegisterSpaceRemoveHook(fn func(txCtx mongo.SessionContext, spaceId string) error)
	// RegisterOwnerChangeHook registers fn to run inside the same transaction
	// that updates a non-1:1 space's owner (ChangeOwner). Call during Init only.
	RegisterOwnerChangeHook(fn func(txCtx mongo.SessionContext, spaceId, newOwnerId string) error)

	app.ComponentRunnable
}

func New() SpaceStatus {
	return &spaceStatus{}
}

type spaceStatus struct {
	conf             Config
	spaces           *mongo.Collection
	childLocks       *mongo.Collection
	verifier         ChangeVerifier
	deleter          SpaceDeleter
	db               db.Database
	deletionLog      deletionlog.DeletionLog
	deletionPeriod   time.Duration
	spaceRemoveHooks []func(txCtx mongo.SessionContext, spaceId string) error
	ownerChangeHooks []func(txCtx mongo.SessionContext, spaceId, newOwnerId string) error
}

func (s *spaceStatus) RegisterSpaceRemoveHook(fn func(txCtx mongo.SessionContext, spaceId string) error) {
	s.spaceRemoveHooks = append(s.spaceRemoveHooks, fn)
}

func (s *spaceStatus) RegisterOwnerChangeHook(fn func(txCtx mongo.SessionContext, spaceId, newOwnerId string) error) {
	s.ownerChangeHooks = append(s.ownerChangeHooks, fn)
}

type findStatusQuery struct {
	SpaceId  string `bson:"_id,omitempty"`
	Status   *int   `bson:"status,omitempty"`
	Type     *int   `bson:"type,omitempty"`
	Identity string `bson:"identity,omitempty"`
}

func newTechAccountQuery(identity string, status int) bson.M {
	return bson.M{
		"identity": identity,
		"$and": []bson.M{
			{
				"$or": []bson.M{
					{"type": SpaceTypeTech},
					{"type": bson.M{"$exists": false}},
				},
			},
			{"status": status},
		},
	}
}

type modifyStatusOp struct {
	Set struct {
		Status               int                                   `bson:"status"`
		DeletionPayloadType  *coordinatorproto.DeletionPayloadType `bson:"deletionPayloadType,omitempty"`
		DeletionPayload      *[]byte                               `bson:"deletionPayload,omitempty"`
		DeletionTimestamp    *int64                                `bson:"deletionTimestamp,omitempty"`
		ToBeDeletedTimestamp *int64                                `bson:"toBeDeletedTimestamp,omitempty"`
		DeletedByParentOwner *bool                                 `bson:"deletedByParentOwner,omitempty"`
	} `bson:"$set"`
}

type insertNewSpaceOp struct {
	Identity    string    `bson:"identity"`
	Status      int       `bson:"status"`
	Type        SpaceType `bson:"type"`
	HeaderType  string    `bson:"headerType,omitempty"`
	IsShareable bool      `bson:"isShareable"`
	SpaceId     string    `bson:"_id"`
	// ParentSpaceId is set for a child space
	ParentSpaceId string `bson:"parentSpaceId,omitempty"`
}

func (s *spaceStatus) AccountDelete(ctx context.Context, payload AccountDeletion) (toBeDeleted int64, err error) {
	var identity string
	if payload.Identity != nil {
		identity = payload.Identity.Account()
	}
	err = s.verifier.Verify(StatusChange{
		DeletionPayloadType: coordinatorproto.DeletionPayloadType_Account,
		DeletionPayload:     payload.DeletionPayload,
		DeletionPayloadId:   payload.DeletionPayloadId,
		Identity:            payload.Identity,
		PeerId:              payload.PeerId,
		NetworkId:           payload.NetworkId,
	})
	if err != nil {
		return
	}
	var (
		tm                   = time.Now()
		deletionTimestamp    = tm.Unix()
		toBeDeletedTimestamp = tm.Add(s.deletionPeriod).Unix()
	)
	err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		// Find tech space with SpaceStatusCreated status for the given identity
		live, err := s.accountStatusFindTx(txCtx, identity, SpaceStatusCreated)
		if err != nil {
			return err
		}
		if !live {
			return coordinatorproto.ErrAccountIsDeleted
		}
		// Find all spaces with SpaceStatusCreated status for the given identity. A 1-1 space is not among
		// them: it belongs to both of its members, and its identity is only the one that signed it first.
		cursor, err := s.spaces.Find(txCtx, bson.M{
			"status":   SpaceStatusCreated,
			"identity": identity,
			"type":     bson.M{"$ne": SpaceTypeOneToOne},
		})
		if err != nil {
			return unexpectedOrTransient(err)
		}
		var spaces []StatusEntry
		if err = cursor.All(txCtx, &spaces); err != nil {
			return unexpectedOrTransient(err)
		}
		if err = s.checkNoChildrenOfOthersTx(txCtx, identity, spaces); err != nil {
			return err
		}

		// Iterate through the spaces and call setStatusTx
		for _, space := range spaces {
			change := StatusChange{
				DeletionPayloadType:  coordinatorproto.DeletionPayloadType_Account,
				DeletionPayload:      payload.DeletionPayload,
				DeletionPayloadId:    payload.DeletionPayloadId,
				Identity:             payload.Identity,
				PeerId:               payload.PeerId,
				NetworkId:            payload.NetworkId,
				Status:               SpaceStatusDeletionPending,
				ToBeDeletedTimestamp: toBeDeletedTimestamp,
				DeletionTimestamp:    deletionTimestamp,
				SpaceId:              space.SpaceId,
			}
			if _, err := s.setStatusTx(txCtx, change, SpaceStatusCreated); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return
	}
	return toBeDeletedTimestamp, nil
}

func (s *spaceStatus) AccountRevertDeletion(ctx context.Context, payload AccountInfo) (err error) {
	var identity string
	if payload.Identity != nil {
		identity = payload.Identity.Account()
	}
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		pending, err := s.accountStatusFindTx(txCtx, identity, SpaceStatusDeletionPending)
		if err != nil {
			return err
		}
		if !pending {
			return coordinatorproto.ErrUnexpected
		}
		// Find all spaces with SpaceStatusDeletionPending status for the given identity. A child that
		// the owner of its parent deleted is not among them: its owner does not take that deletion back.
		cursor, err := s.spaces.Find(txCtx, bson.M{
			"status":               SpaceStatusDeletionPending,
			"identity":             identity,
			"deletedByParentOwner": bson.M{"$ne": true},
		})
		if err != nil {
			return unexpectedOrTransient(err)
		}
		var spaces []StatusEntry
		if err = cursor.All(txCtx, &spaces); err != nil {
			return unexpectedOrTransient(err)
		}

		// Iterate through the spaces and call setStatusTx. The top-level spaces come first, so a child
		// finds a parent that came back with it. A child that its parent refuses stays in deletion.
		sort.SliceStable(spaces, func(i, j int) bool {
			return spaces[i].ParentSpaceId == "" && spaces[j].ParentSpaceId != ""
		})
		for _, space := range spaces {
			if space.ParentSpaceId != "" {
				if _, err := s.parentTx(txCtx, space.ParentSpaceId); err != nil {
					// an error of the database is not a refusal
					if db.IsTransientTransactionError(err) || errors.Is(err, coordinatorproto.ErrUnexpected) {
						return err
					}
					continue
				}
			}
			change := StatusChange{
				Identity:  payload.Identity,
				PeerId:    payload.PeerId,
				NetworkId: payload.NetworkId,
				Status:    SpaceStatusCreated,
				SpaceId:   space.SpaceId,
			}
			if _, err := s.setStatusTx(txCtx, change, SpaceStatusDeletionPending); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *spaceStatus) SpaceDelete(ctx context.Context, payload SpaceDeletion) (toBeDeleted int64, err error) {
	var (
		tm                   = time.Now()
		deletionTimestamp    = tm.Unix()
		toBeDeletedTimestamp = tm.Add(payload.DeletionPeriod).Unix()
		// final is set by the attempt of the transaction that commits: the space was deleted already
		final bool
	)
	err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		final = false
		entry, err := s.getEntryTx(txCtx, payload.SpaceId)
		if err != nil {
			return notFoundOrUnexpected(err)
		}
		switch entry.Type {
		case SpaceTypeOneToOne:
			log.Debug("cannot delete onetoone space", zap.Error(err), zap.String("spaceId", payload.SpaceId))
			return coordinatorproto.ErrUnexpected
		case SpaceTypeTech:
			log.Debug("cannot delete tech space", zap.Error(err), zap.String("spaceId", payload.SpaceId))
			return coordinatorproto.ErrUnexpected
		}
		identity := payload.Identity
		oldStatus := SpaceStatusCreated
		byParentOwner := entry.ParentSpaceId != "" && entry.ParentSpaceId == payload.OwnerOfParent
		if byParentOwner {
			// without an identity the document is matched whoever owns the child
			identity = nil
			// a deletion that the owner of the child made becomes the one of the owner of the parent
			if entry.Status == SpaceStatusDeletionPending && !entry.DeletedByParentOwner {
				oldStatus = SpaceStatusDeletionPending
			}
			if entry.Status == SpaceStatusDeleted {
				if final, err = s.markFinalDeletionTx(txCtx, payload.SpaceId); final || err != nil {
					return err
				}
			}
		}
		change := StatusChange{
			DeletionPayloadType:  coordinatorproto.DeletionPayloadType_Confirm,
			DeletionPayload:      payload.DeletionPayload,
			DeletionPayloadId:    payload.DeletionPayloadId,
			Identity:             identity,
			PeerId:               payload.PeerId,
			NetworkId:            payload.NetworkId,
			Status:               SpaceStatusDeletionPending,
			ToBeDeletedTimestamp: toBeDeletedTimestamp,
			DeletionTimestamp:    deletionTimestamp,
			SpaceId:              payload.SpaceId,
			ByParentOwner:        byParentOwner,
		}
		if _, err = s.setStatusTx(txCtx, change, oldStatus); err != nil {
			return err
		}
		return s.checkNoChildrenTx(txCtx, payload.SpaceId)
	})
	if err != nil {
		return
	}
	if final {
		return 0, coordinatorproto.ErrSpaceIsDeleted
	}
	return toBeDeletedTimestamp, nil
}

// markFinalDeletionTx marks a space whose deletion is final as deleted by the owner of its parent, so
// that no sign takes it back, and tells whether it found such a space.
func (s *spaceStatus) markFinalDeletionTx(txCtx mongo.SessionContext, spaceId string) (final bool, err error) {
	status := SpaceStatusDeleted
	query := findStatusQuery{SpaceId: spaceId, Status: &status}
	res, err := s.spaces.UpdateOne(txCtx, query, bson.M{"$set": bson.M{"deletedByParentOwner": true}})
	if err != nil {
		return false, unexpectedOrTransient(err)
	}
	return res.MatchedCount > 0, nil
}

func (s *spaceStatus) ChangeStatus(ctx context.Context, change StatusChange) (entry StatusEntry, err error) {
	// without an id the queries match any space of the account
	if change.SpaceId == "" {
		return StatusEntry{}, coordinatorproto.ErrUnexpected
	}
	switch change.Status {
	case SpaceStatusCreated:
		err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			// the owner of a child does not take back a deletion that the owner of the parent made
			if current, err := s.getEntryTx(txCtx, change.SpaceId); err == nil && current.DeletedByParentOwner &&
				change.Identity != nil && current.Identity == change.Identity.Account() {
				return coordinatorproto.ErrParentPermissionDenied
			}
			if entry, err = s.setStatusTx(txCtx, change, SpaceStatusDeletionPending); err != nil {
				return err
			}
			// a child comes back only under a parent that is neither deleted nor in deletion
			if entry.ParentSpaceId != "" {
				if _, err = s.parentTx(txCtx, entry.ParentSpaceId); err != nil {
					return err
				}
			}
			return s.checkLimitTx(txCtx, change.Identity)
		})
		return
	case SpaceStatusDeletionPending:
		tm := time.Now()
		change.DeletionTimestamp = tm.Unix()
		change.ToBeDeletedTimestamp = tm.Add(s.deletionPeriod).Unix()
		err = s.verifier.Verify(change)
		if err != nil {
			log.Debug("failed to verify payload", zap.Error(err))
			return StatusEntry{}, coordinatorproto.ErrUnexpected
		}
		var final bool
		err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			final = false
			current, err := s.getEntryTx(txCtx, change.SpaceId)
			if err != nil {
				return unexpectedOrTransient(err)
			}
			// a 1-1 space belongs to both of its members, so neither of them deletes it
			if current.Type == SpaceTypeOneToOne {
				return coordinatorproto.ErrUnexpected
			}
			// a deletion that is final becomes the one of the owner of the parent
			if change.ByParentOwner {
				if final, err = s.markFinalDeletionTx(txCtx, change.SpaceId); final || err != nil {
					return err
				}
			}
			if entry, err = s.setStatusTx(txCtx, change, SpaceStatusCreated); err != nil {
				return err
			}
			return s.checkNoChildrenTx(txCtx, change.SpaceId)
		})
		if err == nil && final {
			err = coordinatorproto.ErrSpaceIsDeleted
		}
		return
	default:
		return StatusEntry{}, coordinatorproto.ErrUnexpected
	}
}

func (s *spaceStatus) setStatus(ctx context.Context, change StatusChange, oldStatus int) (entry StatusEntry, err error) {
	err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		entry, err = s.setStatusTx(txCtx, change, oldStatus)
		return err
	})
	return
}

func (s *spaceStatus) setStatusTx(txCtx mongo.SessionContext, change StatusChange, oldStatus int) (entry StatusEntry, err error) {
	entry, err = s.modifyStatus(txCtx, change, oldStatus)
	if err != nil {
		return
	}
	var status deletionlog.Status
	switch change.Status {
	case SpaceStatusDeletionPending:
		status = deletionlog.StatusRemovePrepare
	case SpaceStatusCreated:
		status = deletionlog.StatusOk
	case SpaceStatusDeleted:
		status = deletionlog.StatusRemove
	default:
		log.Error("unexpected space status", zap.Int("status", change.Status))
		err = coordinatorproto.ErrUnexpected
		return
	}
	_, err = s.deletionLog.Add(txCtx, change.SpaceId, entry.Identity, status)
	if err != nil {
		return
	}
	if status == deletionlog.StatusRemove {
		for _, hook := range s.spaceRemoveHooks {
			if err = hook(txCtx, change.SpaceId); err != nil {
				return
			}
		}
	}
	return
}

func (s *spaceStatus) modifyStatus(ctx context.Context, change StatusChange, oldStatus int) (entry StatusEntry, err error) {
	var encodedIdentity string
	if change.Identity != nil {
		encodedIdentity = change.Identity.Account()
	}
	op := modifyStatusOp{}
	op.Set.Status = change.Status
	switch change.Status {
	case SpaceStatusDeletionPending:
		// setting deletion data to the values from the change
		op.Set.DeletionPayload = &change.DeletionPayload
		op.Set.DeletionPayloadType = &change.DeletionPayloadType
		op.Set.DeletionTimestamp = &change.DeletionTimestamp
		op.Set.ToBeDeletedTimestamp = &change.ToBeDeletedTimestamp
		if change.ByParentOwner {
			op.Set.DeletedByParentOwner = &change.ByParentOwner
		}
	case SpaceStatusCreated:
		// setting deletion data to empty values
		emptyPayload := []byte(nil)
		var (
			emptyTimestamp   int64
			emptyPayloadType coordinatorproto.DeletionPayloadType
		)
		op.Set.DeletionPayload = &emptyPayload
		op.Set.DeletionPayloadType = &emptyPayloadType
		op.Set.DeletionTimestamp = &emptyTimestamp
		op.Set.ToBeDeletedTimestamp = &emptyTimestamp
	default:
		// don't change anything (e.g. deletion data stays from SpaceStatusDeletionPending)
	}
	res := s.spaces.FindOneAndUpdate(ctx, findStatusQuery{
		SpaceId:  change.SpaceId,
		Status:   &oldStatus,
		Identity: encodedIdentity,
	}, op, options.FindOneAndUpdate().SetReturnDocument(options.After))
	if err = res.Err(); err != nil {
		// Only a query that matched no document means the status precondition
		// failed. A WriteConflict (or other transient transaction error) keeps
		// its label so the enclosing Tx can retry it.
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return StatusEntry{}, notFoundOrUnexpected(err)
		}
		curStatus, err := s.Status(ctx, change.SpaceId)
		if err != nil {
			return StatusEntry{}, notFoundOrUnexpected(err)
		}
		return StatusEntry{}, incorrectStatusError(curStatus.Status)
	}
	err = res.Decode(&entry)
	if err != nil {
		log.Debug("failed to decode entry", zap.Error(err))
		err = coordinatorproto.ErrUnexpected
	}
	return
}

func (s *spaceStatus) Status(ctx context.Context, spaceId string) (entry StatusEntry, err error) {
	res := s.spaces.FindOne(ctx, findStatusQuery{
		SpaceId: spaceId,
	})
	if res.Err() != nil {
		return StatusEntry{}, notFoundOrUnexpected(res.Err())
	}
	err = res.Decode(&entry)
	return
}

func (s *spaceStatus) Children(ctx context.Context, parentSpaceId string) (children []StatusEntry, err error) {
	cur, err := s.spaces.Find(ctx, childrenQuery(parentSpaceId), options.Find().SetSort(bson.M{"_id": 1}))
	if err != nil {
		return nil, unexpectedOrTransient(err)
	}
	if err = cur.All(ctx, &children); err != nil {
		return nil, unexpectedOrTransient(err)
	}
	return children, nil
}

func (s *spaceStatus) StatusMany(ctx context.Context, spaceIds []string) (entries map[string]StatusEntry, err error) {
	entries = make(map[string]StatusEntry, len(spaceIds))
	if len(spaceIds) == 0 {
		return entries, nil
	}
	cur, err := s.spaces.Find(ctx, bson.M{"_id": bson.M{"$in": spaceIds}})
	if err != nil {
		return nil, unexpectedOrTransient(err)
	}
	defer func() {
		_ = cur.Close(ctx)
	}()
	for cur.Next(ctx) {
		var entry StatusEntry
		if err = cur.Decode(&entry); err != nil {
			return nil, unexpectedOrTransient(err)
		}
		entries[entry.SpaceId] = entry
	}
	if err = cur.Err(); err != nil {
		return nil, unexpectedOrTransient(err)
	}
	return entries, nil
}

func (s *spaceStatus) accountStatusFindTx(txCtx mongo.SessionContext, identity string, status int) (found bool, err error) {
	return s.existsTx(txCtx, newTechAccountQuery(identity, status))
}

// accountDeletedTx reports a deleted account: a tech space, or a legacy
// untyped space deleted with its account, is deleted and no tech-like
// space is live.
func (s *spaceStatus) accountDeletedTx(txCtx mongo.SessionContext, identity string) (bool, error) {
	deleted, err := s.existsTx(txCtx, bson.M{
		"identity": identity,
		"status":   SpaceStatusDeleted,
		"$or": []bson.M{
			{"type": SpaceTypeTech},
			{"type": bson.M{"$exists": false}, "deletionPayloadType": coordinatorproto.DeletionPayloadType_Account},
		},
	})
	if err != nil || !deleted {
		return false, err
	}
	live, err := s.accountStatusFindTx(txCtx, identity, SpaceStatusCreated)
	if err != nil {
		return false, err
	}
	return !live, nil
}

func (s *spaceStatus) existsTx(txCtx mongo.SessionContext, filter any) (bool, error) {
	err := s.spaces.FindOne(txCtx, filter).Err()
	if err == nil {
		return true, nil
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if !db.IsTransientTransactionError(err) {
		log.Info("unexpected error received", zap.Error(err))
	}
	return false, unexpectedOrTransient(err)
}

func (s *spaceStatus) getEntryTx(txCtx mongo.SessionContext, spaceId string) (entry StatusEntry, err error) {
	err = s.spaces.FindOne(txCtx, findStatusQuery{
		SpaceId: spaceId,
	}).Decode(&entry)
	return
}

// childrenQuery matches the children of a space. A child is one until its deletion is final.
func childrenQuery(parentSpaceId string) bson.M {
	return bson.M{
		"parentSpaceId": parentSpaceId,
		"status":        bson.M{"$ne": SpaceStatusDeleted},
	}
}

// checkNoChildrenTx refuses the deletion of a space that still has children: they would be left
// without the owner that answers for them. It runs after the deletion passed its own checks, so only
// an account that may delete the space learns that it has children.
func (s *spaceStatus) checkNoChildrenTx(txCtx mongo.SessionContext, spaceId string) error {
	count, err := s.spaces.CountDocuments(txCtx, childrenQuery(spaceId), options.Count().SetLimit(1))
	if err != nil {
		return unexpectedOrTransient(err)
	}
	if count > 0 {
		return coordinatorproto.ErrSpaceHasChildren
	}
	return nil
}

// checkNoChildrenOfOthersTx refuses the deletion of an account while a space it owns has a child of
// another account: the child would be left without a parent. The children the account owns itself are
// deleted with it.
func (s *spaceStatus) checkNoChildrenOfOthersTx(txCtx mongo.SessionContext, identity string, owned []StatusEntry) error {
	var parentIds []string
	for _, space := range owned {
		if canParent(space.Type, space.HeaderType) {
			parentIds = append(parentIds, space.SpaceId)
		}
	}
	if len(parentIds) == 0 {
		return nil
	}
	count, err := s.spaces.CountDocuments(txCtx, bson.M{
		"parentSpaceId": bson.M{"$in": parentIds},
		"status":        bson.M{"$ne": SpaceStatusDeleted},
		"identity":      bson.M{"$ne": identity},
	}, options.Count().SetLimit(1))
	if err != nil {
		return unexpectedOrTransient(err)
	}
	if count > 0 {
		return coordinatorproto.ErrSpaceHasChildren
	}
	return nil
}

func (s *spaceStatus) NewStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool) error {
	return s.newStatus(ctx, spaceId, identity, spaceType, headerType, force, "", nil, false)
}

func (s *spaceStatus) NewChildStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool, parentSpaceId string, limit ChildSpacesLimit, creatorChecked bool) error {
	if parentSpaceId == "" {
		return coordinatorproto.ErrParentSpaceInvalid
	}
	return s.newStatus(ctx, spaceId, identity, spaceType, headerType, force, parentSpaceId, limit, creatorChecked)
}

// TakesChildPlace tells whether a sign registers a child anew and so takes a place, under its parent
// and in the limit of the parent's owner: the child is not registered, or its deletion is final and
// the sign is forced, which takes it back. A registered child holds its place until its deletion is
// final, and a sign of it takes none. No sign takes back a child that the owner of its parent deleted.
func TakesChildPlace(registered bool, child StatusEntry, force bool) bool {
	return !registered || (force && child.Status == SpaceStatusDeleted && !child.DeletedByParentOwner)
}

// parentTx returns the parent of a child that is being registered or taken back from its deletion, if
// it can take the child. Its write makes the transaction conflict with a deletion of the parent and
// with another registration under it, so each of them sees the other.
func (s *spaceStatus) parentTx(txCtx mongo.SessionContext, parentSpaceId string) (parent StatusEntry, err error) {
	err = s.spaces.FindOneAndUpdate(txCtx,
		bson.M{"_id": parentSpaceId},
		bson.M{"$inc": bson.M{"childRev": 1}},
	).Decode(&parent)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			// the coordinator does not know the parent
			return StatusEntry{}, coordinatorproto.ErrParentSpaceNotAvailable
		}
		return StatusEntry{}, unexpectedOrTransient(err)
	}
	return parent, CheckParent(parent)
}

// checkChildSpacesLimitTx refuses a child that takes the owner of its parent over the owner's
// childSpacesLimit. It runs after the child is stored, so the count includes it.
func (s *spaceStatus) checkChildSpacesLimitTx(txCtx mongo.SessionContext, owner string, limit ChildSpacesLimit) error {
	// Two transactions that register a child for one owner under different parents do not see each
	// other's child. The write to the owner's document makes them conflict, so the later one runs
	// again and counts the child of the first.
	_, err := s.childLocks.UpdateOne(txCtx,
		bson.M{"_id": owner},
		bson.M{"$inc": bson.M{"rev": 1}},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		return unexpectedOrTransient(err)
	}
	allowed, err := limit(txCtx, owner)
	if err != nil {
		return err
	}
	count, err := s.countChildrenOfOwnerTx(txCtx, owner)
	if err != nil {
		return unexpectedOrTransient(err)
	}
	if count > int64(allowed) {
		return coordinatorproto.ErrChildSpacesLimitReached
	}
	return nil
}

// countChildrenOfOwnerTx counts the children of every organization the account owns now, so the
// children of a parent follow a change of its owner. A child counts until its deletion is final,
// whatever became of its parent.
func (s *spaceStatus) countChildrenOfOwnerTx(txCtx mongo.SessionContext, owner string) (count int64, err error) {
	// only an organization has children, see canParent
	cur, err := s.spaces.Find(txCtx, bson.M{
		"identity":   owner,
		"type":       SpaceTypeRegular,
		"headerType": anyOrganizationType,
	}, options.Find().SetProjection(bson.M{"_id": 1}))
	if err != nil {
		return 0, err
	}
	var owned []struct {
		SpaceId string `bson:"_id"`
	}
	if err = cur.All(txCtx, &owned); err != nil {
		return 0, err
	}
	parentIds := make([]string, 0, len(owned))
	for _, space := range owned {
		parentIds = append(parentIds, space.SpaceId)
	}
	return s.spaces.CountDocuments(txCtx, bson.M{
		"parentSpaceId": bson.M{"$in": parentIds},
		"status":        bson.M{"$ne": SpaceStatusDeleted},
	})
}

func (s *spaceStatus) newStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool, parentSpaceId string, limit ChildSpacesLimit, creatorChecked bool) error {
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		pending, err := s.accountStatusFindTx(txCtx, identity.Account(), SpaceStatusDeletionPending)
		if err != nil {
			return err
		}
		if pending {
			return coordinatorproto.ErrAccountIsDeleted
		}
		isChild := parentSpaceId != ""
		entry, err := s.Status(txCtx, spaceId)
		notFound := err == coordinatorproto.ErrSpaceNotExists
		if err != nil && !notFound {
			return err
		}
		live := entry.Status == SpaceStatusCreated && !notFound
		if live && entry.Type != SpaceTypeOneToOne {
			// save back compatibility
			return nil
		}
		if live || notFound || force {
			// a deleted account registers and revives nothing, and signs no 1-1 space that stays for the
			// other member; an identity that still has a live tech space keeps registering
			deleted, err := s.accountDeletedTx(txCtx, identity.Account())
			if err != nil {
				return err
			}
			if deleted {
				return coordinatorproto.ErrAccountIsDeleted
			}
		}
		if live {
			return nil
		}
		// only a child that takes a place is checked against the limit
		takesPlace := isChild && TakesChildPlace(!notFound, entry, force)
		if takesPlace && !creatorChecked {
			return ErrChildTakesPlace
		}
		// a child that takes a place needs its parent, and so does one that a forced sign takes back from
		// its deletion: a child comes back only under a parent that is neither deleted nor in deletion
		takesBack := isChild && !notFound && force && !entry.DeletedByParentOwner
		var parent StatusEntry
		if takesPlace || takesBack {
			if parent, err = s.parentTx(txCtx, parentSpaceId); err != nil {
				return err
			}
		}
		var inserted bool
		if notFound {
			if _, err = s.spaces.InsertOne(txCtx, insertNewSpaceOp{
				Identity:      identity.Account(),
				Status:        SpaceStatusCreated,
				SpaceId:       spaceId,
				Type:          spaceType,
				HeaderType:    headerType,
				ParentSpaceId: parentSpaceId,
				IsShareable:   isChild,
			}); err != nil {
				return err
			} else {
				inserted = true
			}
		}
		if !inserted {
			// a forced sign takes a deleted space back, but not a child that the owner of its parent deleted
			if force && !entry.DeletedByParentOwner {
				if _, err = s.setStatusTx(txCtx, StatusChange{
					Identity: identity,
					Status:   SpaceStatusCreated,
					SpaceId:  spaceId,
				}, entry.Status); err != nil {
					return err
				}
			} else {
				return coordinatorproto.ErrSpaceIsDeleted
			}
		}
		if err = s.checkLimitTx(txCtx, identity); err != nil {
			return err
		}
		if takesPlace {
			return s.checkChildSpacesLimitTx(txCtx, parent.Identity, limit)
		}
		return nil
	})
}

func (s *spaceStatus) MakeShareable(ctx context.Context, spaceId string, spaceType SpaceType, limit uint32) (err error) {
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		entry, err := s.Status(txCtx, spaceId)
		if err != nil {
			return err
		}
		// a space in deletion, alone or with its account, stays as it is
		if entry.Status != SpaceStatusCreated {
			return coordinatorproto.ErrSpaceIsDeleted
		}
		// already shareable
		if entry.IsShareable {
			return nil
		}
		// a child space is outside the shared spaces limit: it neither counts against it nor is held by it
		if entry.ParentSpaceId == "" {
			count, err := s.spaces.CountDocuments(txCtx, bson.M{
				"identity":      entry.Identity,
				"type":          spaceType,
				"status":        SpaceStatusCreated,
				"isShareable":   true,
				"parentSpaceId": bson.M{"$exists": false},
			})
			if err != nil {
				return err
			}
			if uint32(count) >= limit {
				return coordinatorproto.ErrSpaceLimitReached
			}
		}
		_, err = s.spaces.UpdateOne(txCtx, bson.D{{"_id", spaceId}}, bson.D{{"$set", bson.D{{"isShareable", true}}}})
		return err
	})
}

func (s *spaceStatus) MakeUnshareable(ctx context.Context, spaceId string) (err error) {
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		entry, err := s.Status(txCtx, spaceId)
		if err != nil {
			return err
		}
		// already shareable
		if !entry.IsShareable {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = s.spaces.UpdateOne(txCtx, bson.D{{"_id", spaceId}}, bson.D{{"$set", bson.D{{"isShareable", false}}}})
		return err
	})
}

type byIdentityAndStatus struct {
	Identity string `bson:"identity"`
	Status   int    `bson:"status"`
}

func (s *spaceStatus) checkLimitTx(txCtx mongo.SessionContext, identity crypto.PubKey) (err error) {
	if s.conf.SpaceLimit <= 0 {
		return
	}
	count, err := s.spaces.CountDocuments(txCtx, byIdentityAndStatus{
		Identity: identity.Account(),
		Status:   SpaceStatusCreated,
	})
	if err != nil {
		return
	}
	if count > int64(s.conf.SpaceLimit) {
		return coordinatorproto.ErrSpaceLimitReached
	}
	return
}

func (s *spaceStatus) ChangeOwner(ctx context.Context, spaceId, ownerId string) (err error) {
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		res, err := s.spaces.UpdateOne(txCtx, bson.M{
			"_id":  spaceId,
			"type": bson.M{"$ne": SpaceTypeOneToOne},
		}, bson.D{{"$set", bson.D{
			{"identity", ownerId},
		}}})
		if err != nil {
			return unexpectedOrTransient(err)
		}
		if res.MatchedCount == 0 {
			return nil
		}
		for _, hook := range s.ownerChangeHooks {
			if err = hook(txCtx, spaceId, ownerId); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *spaceStatus) Init(a *app.App) (err error) {
	s.db = a.MustComponent(db.CName).(db.Database)
	s.spaces = s.db.Db().Collection(collName)
	s.childLocks = s.db.Db().Collection(childLocksCollName)
	s.verifier = getChangeVerifier()
	s.conf = a.MustComponent("config").(configProvider).GetSpaceStatus()
	s.deletionPeriod = s.conf.GetDeletionPeriod()
	s.deleter = getSpaceDeleter(s.conf.RunSeconds, s.deletionPeriod)
	s.deletionLog = app.MustComponent[deletionlog.DeletionLog](a)
	return
}

func (s *spaceStatus) Name() (name string) {
	return CName
}

func (s *spaceStatus) Run(ctx context.Context) (err error) {
	_ = s.spaces.Database().CreateCollection(ctx, collName)
	_ = s.spaces.Database().CreateCollection(ctx, childLocksCollName)
	if _, err = s.spaces.Indexes().CreateMany(ctx, []mongo.IndexModel{
		// serves the organizations of an owner
		{Keys: bson.D{{Key: "identity", Value: 1}, {Key: "type", Value: 1}, {Key: "headerType", Value: 1}, {Key: "_id", Value: 1}}},
		// serves the children of a parent; top-level spaces have no such field and stay out of it
		{
			Keys:    bson.D{{Key: "parentSpaceId", Value: 1}, {Key: "status", Value: 1}},
			Options: options.Index().SetPartialFilterExpression(bson.M{"parentSpaceId": bson.M{"$exists": true}}),
		},
		// serves the deleter, which looks for the few spaces in deletion in every period
		{
			Keys:    bson.D{{Key: "status", Value: 1}, {Key: "type", Value: 1}, {Key: "toBeDeletedTimestamp", Value: 1}},
			Options: options.Index().SetPartialFilterExpression(bson.M{"status": SpaceStatusDeletionPending}),
		},
	}); err != nil {
		return err
	}
	s.deleter.Run(s.spaces, s.finishDeletion)
	return
}

// finishDeletion ends the deletion of a pending space. A 1-1 space is restored: it belongs to both of
// its members, and the deletion was made for only one of them.
func (s *spaceStatus) finishDeletion(ctx context.Context, entry *StatusEntry) (err error) {
	if entry.Type == SpaceTypeOneToOne {
		return s.restoreOneToOne(ctx, entry.SpaceId)
	}
	_, err = s.setStatus(ctx, StatusChange{Status: SpaceStatusDeleted, SpaceId: entry.SpaceId}, SpaceStatusDeletionPending)
	return err
}

func (s *spaceStatus) restoreOneToOne(ctx context.Context, spaceId string) (err error) {
	err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		entry, err := s.modifyStatus(txCtx, StatusChange{Status: SpaceStatusCreated, SpaceId: spaceId}, SpaceStatusDeletionPending)
		if err != nil {
			return err
		}
		id, err := s.deletionLog.Add(txCtx, spaceId, entry.Identity, deletionlog.StatusOk)
		if err != nil {
			return err
		}
		// The ids of records that two coordinators add in the same second are in no order, and a node
		// reads only what comes after the last record it saw, of any space. When the restore is not
		// the last one, nothing is written and the next run tries again. The check doesn't see a record
		// that another transaction commits at the same moment.
		last, err := s.deletionLog.Last(txCtx)
		if err != nil {
			return err
		}
		if last.Id.Hex() != id {
			return errRestoreNotLast
		}
		return nil
	})
	switch {
	case err == nil:
		log.Info("restored a 1-1 space that was in deletion", zap.String("spaceId", spaceId))
	case errors.Is(err, errRestoreNotLast), errors.Is(err, coordinatorproto.ErrSpaceIsCreated), ctx.Err() != nil:
		// it waits for the next run, another coordinator restored it, or this one stops
	default:
		log.Warn("failed to restore a 1-1 space that is in deletion", zap.String("spaceId", spaceId), zap.Error(err))
	}
	return err
}

func (s *spaceStatus) Close(ctx context.Context) (err error) {
	if s.deleter != nil {
		s.deleter.Close()
	}
	return
}

func notFoundOrUnexpected(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return coordinatorproto.ErrSpaceNotExists
	} else if db.IsTransientTransactionError(err) {
		// keep the retry label so the enclosing Tx can retry
		return err
	} else {
		log.Info("unexpected error received", zap.Error(err))
		return coordinatorproto.ErrUnexpected
	}
}

// unexpectedOrTransient preserves a transient transaction error (e.g. a mongo
// WriteConflict) so the enclosing Tx can retry it, while mapping any other
// error to the generic ErrUnexpected sentinel.
func unexpectedOrTransient(err error) error {
	if db.IsTransientTransactionError(err) {
		return err
	}
	return coordinatorproto.ErrUnexpected
}

func incorrectStatusError(curStatus int) (err error) {
	switch curStatus {
	case SpaceStatusCreated:
		return coordinatorproto.ErrSpaceIsCreated
	case SpaceStatusDeletionPending:
		return coordinatorproto.ErrSpaceDeletionPending
	default:
		return coordinatorproto.ErrSpaceIsDeleted
	}
}
