//go:generate mockgen -destination mock_spacestatus/mock_spacestatus.go github.com/anyproto/any-sync-coordinator/spacestatus SpaceStatus
package spacestatus

import (
	"context"
	"errors"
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
)

const collName = "spaces"

type configProvider interface {
	GetSpaceStatus() Config
}

type SpaceStatus interface {
	NewStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool) (err error)
	// ChangeStatus is deprecated, use only for backwards compatibility
	ChangeStatus(ctx context.Context, change StatusChange) (entry StatusEntry, err error)
	ChangeOwner(ctx context.Context, spaceId, newOwnerId string) (err error)
	SpaceDelete(ctx context.Context, payload SpaceDeletion) (toBeDeleted int64, err error)
	AccountDelete(ctx context.Context, payload AccountDeletion) (toBeDeleted int64, err error)
	AccountRevertDeletion(ctx context.Context, payload AccountInfo) (err error)
	Status(ctx context.Context, spaceId string) (entry StatusEntry, err error)
	StatusMany(ctx context.Context, spaceIds []string) (entries map[string]StatusEntry, err error)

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
	} `bson:"$set"`
}

type insertNewSpaceOp struct {
	Identity    string    `bson:"identity"`
	Status      int       `bson:"status"`
	Type        SpaceType `bson:"type"`
	HeaderType  string    `bson:"headerType,omitempty"`
	IsShareable bool      `bson:"isShareable"`
	SpaceId     string    `bson:"_id"`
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
		status := SpaceStatusCreated
		// Find all spaces with SpaceStatusCreated status for the given identity
		cursor, err := s.spaces.Find(txCtx, findStatusQuery{
			Status:   &status,
			Identity: identity,
		})
		if err != nil {
			return unexpectedOrTransient(err)
		}
		var spaces []StatusEntry
		if err = cursor.All(txCtx, &spaces); err != nil {
			return unexpectedOrTransient(err)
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
		status := SpaceStatusDeletionPending
		// Find all spaces with SpaceStatusDeletionPending status for the given identity
		cursor, err := s.spaces.Find(txCtx, findStatusQuery{
			Status:   &status,
			Identity: identity,
		})
		if err != nil {
			return unexpectedOrTransient(err)
		}
		var spaces []StatusEntry
		if err = cursor.All(txCtx, &spaces); err != nil {
			return unexpectedOrTransient(err)
		}

		// Iterate through the spaces and call setStatusTx
		for _, space := range spaces {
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
	)
	err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		spType, err := s.getSpaceTypeTx(txCtx, payload.SpaceId)
		if err != nil {
			if db.IsTransientTransactionError(err) {
				return err
			}
			return coordinatorproto.ErrSpaceNotExists
		}
		switch spType {
		case SpaceTypeOneToOne:
			log.Debug("cannot delete onetoone space", zap.Error(err), zap.String("spaceId", payload.SpaceId))
			return coordinatorproto.ErrUnexpected
		case SpaceTypeTech:
			log.Debug("cannot delete tech space", zap.Error(err), zap.String("spaceId", payload.SpaceId))
			return coordinatorproto.ErrUnexpected
		}
		change := StatusChange{
			DeletionPayloadType:  coordinatorproto.DeletionPayloadType_Confirm,
			DeletionPayload:      payload.DeletionPayload,
			DeletionPayloadId:    payload.DeletionPayloadId,
			Identity:             payload.Identity,
			PeerId:               payload.PeerId,
			NetworkId:            payload.NetworkId,
			Status:               SpaceStatusDeletionPending,
			ToBeDeletedTimestamp: toBeDeletedTimestamp,
			DeletionTimestamp:    deletionTimestamp,
			SpaceId:              payload.SpaceId,
		}
		_, err = s.setStatusTx(txCtx, change, SpaceStatusCreated)
		return err
	})
	if err != nil {
		return
	}
	return toBeDeletedTimestamp, nil
}

func (s *spaceStatus) ChangeStatus(ctx context.Context, change StatusChange) (entry StatusEntry, err error) {
	switch change.Status {
	case SpaceStatusCreated:
		err = s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			if entry, err = s.setStatusTx(txCtx, change, SpaceStatusDeletionPending); err != nil {
				return err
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
		return s.setStatus(ctx, change, SpaceStatusCreated)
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
	if res.Err() != nil {
		// A WriteConflict (or other transient transaction error) must be
		// propagated with its label intact so the enclosing Tx can retry it;
		// it does not mean the status precondition failed.
		if db.IsTransientTransactionError(res.Err()) {
			return StatusEntry{}, res.Err()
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

func (s *spaceStatus) getSpaceTypeTx(txCtx mongo.SessionContext, spaceId string) (spaceType SpaceType, err error) {
	var entry StatusEntry
	err = s.spaces.FindOne(txCtx, findStatusQuery{
		SpaceId: spaceId,
	}).Decode(&entry)
	if err != nil {
		return
	}
	return entry.Type, nil
}

func (s *spaceStatus) NewStatus(ctx context.Context, spaceId string, identity crypto.PubKey, spaceType SpaceType, headerType string, force bool) error {
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		pending, err := s.accountStatusFindTx(txCtx, identity.Account(), SpaceStatusDeletionPending)
		if err != nil {
			return err
		}
		if pending {
			return coordinatorproto.ErrAccountIsDeleted
		}
		entry, err := s.Status(txCtx, spaceId)
		notFound := err == coordinatorproto.ErrSpaceNotExists
		if err != nil && !notFound {
			return err
		}
		if entry.Status == SpaceStatusCreated && !notFound {
			// save back compatibility
			return nil
		}
		if notFound || force {
			// a deleted account registers and revives nothing; an identity
			// that still has a live tech space keeps registering
			deleted, err := s.accountDeletedTx(txCtx, identity.Account())
			if err != nil {
				return err
			}
			if deleted {
				return coordinatorproto.ErrAccountIsDeleted
			}
		}
		var inserted bool
		if notFound {
			if _, err = s.spaces.InsertOne(txCtx, insertNewSpaceOp{
				Identity:   identity.Account(),
				Status:     SpaceStatusCreated,
				SpaceId:    spaceId,
				Type:       spaceType,
				HeaderType: headerType,
			}); err != nil {
				return err
			} else {
				inserted = true
			}
		}
		if !inserted {
			if force {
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
		count, err := s.spaces.CountDocuments(txCtx, bson.D{
			{"identity", entry.Identity},
			{"type", spaceType},
			{"status", SpaceStatusCreated},
			{"isShareable", true},
		})
		if err != nil {
			return err
		}
		if uint32(count) >= limit {
			return coordinatorproto.ErrSpaceLimitReached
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
	s.verifier = getChangeVerifier()
	s.conf = a.MustComponent("config").(configProvider).GetSpaceStatus()
	s.deletionPeriod = time.Duration(s.conf.DeletionPeriodDays*24) * time.Hour
	s.deleter = getSpaceDeleter(s.conf.RunSeconds, s.deletionPeriod)
	s.deletionLog = app.MustComponent[deletionlog.DeletionLog](a)
	return
}

func (s *spaceStatus) Name() (name string) {
	return CName
}

func (s *spaceStatus) Run(ctx context.Context) (err error) {
	_ = s.spaces.Database().CreateCollection(ctx, collName)
	s.deleter.Run(s.spaces, func(ctx context.Context, spaceId string) error {
		_, err = s.setStatus(
			ctx,
			StatusChange{
				Status:  SpaceStatusDeleted,
				SpaceId: spaceId,
			},
			SpaceStatusDeletionPending,
		)
		return err
	})
	return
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
