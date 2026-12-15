package syncgrants

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

const (
	cohortMetaId         = "_meta"
	cohortApplyChunkSize = 500
	cohortLockTTL        = 15 * time.Minute

	cohortOpSnapshot = "snapshot"
	cohortOpGrant    = "grant"
	cohortOpDrop     = "drop"
)

var (
	// ErrCohortNotFrozen is returned when CohortGrant is called before CohortSnapshot has frozen the cohort.
	ErrCohortNotFrozen = errors.New("transition cohort snapshot has not been frozen")
	// ErrCohortInProgress is returned when another snapshot, grant, or drop operation holds the cohort _meta lock.
	ErrCohortInProgress = errors.New("transition cohort operation already in progress")
	// ErrCohortMetaMissing is returned when CohortDrop finds no _meta sentinel in the target collection.
	ErrCohortMetaMissing = errors.New("transition cohort _meta sentinel not found")
)

// CohortSnapshotResult reports the outcome of a CohortSnapshot operation.
type CohortSnapshotResult struct {
	Accounts      int
	AlreadyFrozen bool
}

// CohortReconcileResult reports the outcome of a CohortReconcile scan against live tech spaces.
type CohortReconcileResult struct {
	Checked    int
	Tombstoned int
}

type cohortMetaDoc struct {
	FrozenAt      time.Time `bson:"frozenAt,omitempty"`
	GrantedAt     time.Time `bson:"grantedAt,omitempty"`
	LockExpiresAt time.Time `bson:"lockExpiresAt,omitempty"`
	UpdatedAt     time.Time `bson:"updatedAt,omitempty"`
	Id            string    `bson:"_id"`
	ActiveOp      string    `bson:"activeOp,omitempty"`
	LockOwner     string    `bson:"lockOwner,omitempty"`
	ValidUntil    int64     `bson:"validUntil,omitempty"`
	Frozen        bool      `bson:"frozen"`
}

type cohortDoc struct {
	CreatedAt time.Time `bson:"createdAt"`
	Identity  string    `bson:"_id"`
	SpaceIds  []string  `bson:"spaceIds"`
}

type spaceIdentityRow struct {
	SpaceId  string `bson:"_id"`
	Identity string `bson:"identity"`
}

func (s *syncGrants) CohortSnapshot(ctx context.Context) (res CohortSnapshotResult, err error) {
	cohortColl := s.cohortCollection()
	now := s.now().UTC()
	token := newCohortLockOwner()

	meta, exists, err := s.readCohortMeta(ctx)
	if err != nil {
		return CohortSnapshotResult{}, err
	}
	if exists && meta.Frozen {
		if meta.ActiveOp == cohortOpDrop && now.Before(meta.LockExpiresAt) {
			return CohortSnapshotResult{}, ErrCohortInProgress
		}
		count, countErr := s.countCohortAccounts(ctx)
		if countErr != nil {
			return CohortSnapshotResult{}, countErr
		}
		return CohortSnapshotResult{
			Accounts:      count,
			AlreadyFrozen: true,
		}, nil
	}

	needPartialClean := false
	if !exists {
		existingCount, countErr := cohortColl.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(1))
		if countErr != nil {
			return CohortSnapshotResult{}, countErr
		}
		if existingCount > 0 {
			return CohortSnapshotResult{}, fmt.Errorf("collection %q contains documents without %s sentinel", s.cohortCollName, cohortMetaId)
		}
		_ = cohortColl.Database().CreateCollection(ctx, s.cohortCollName)
		_, insErr := cohortColl.InsertOne(ctx, cohortMetaDoc{
			Id:            cohortMetaId,
			ActiveOp:      cohortOpSnapshot,
			LockOwner:     token,
			LockExpiresAt: now.Add(cohortLockTTL),
			UpdatedAt:     now,
			Frozen:        false,
		})
		if mongo.IsDuplicateKeyError(insErr) {
			exists = true
		} else if insErr != nil {
			return CohortSnapshotResult{}, insErr
		}
	}
	if exists {
		acquired, lockErr := s.acquireUnfrozenSnapshotLock(ctx, token, now)
		if lockErr != nil {
			return CohortSnapshotResult{}, lockErr
		}
		if !acquired {
			latest, latestExists, readErr := s.readCohortMeta(ctx)
			if readErr != nil {
				return CohortSnapshotResult{}, readErr
			}
			if latestExists && latest.Frozen {
				count, countErr := s.countCohortAccounts(ctx)
				if countErr != nil {
					return CohortSnapshotResult{}, countErr
				}
				return CohortSnapshotResult{
					Accounts:      count,
					AlreadyFrozen: true,
				}, nil
			}
			return CohortSnapshotResult{}, ErrCohortInProgress
		}
		needPartialClean = true
	}

	released := false
	defer func() {
		if !released {
			s.releaseCohortLock(context.WithoutCancel(ctx), token)
		}
	}()

	if needPartialClean {
		if _, err = cohortColl.DeleteMany(ctx, bson.D{
			{Key: "_id", Value: bson.D{{Key: "$ne", Value: cohortMetaId}}},
		}); err != nil {
			return CohortSnapshotResult{}, err
		}
	}

	if _, err = cohortColl.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "spaceIds", Value: 1}},
	}); err != nil {
		return CohortSnapshotResult{}, err
	}

	if s.onCohortOp != nil {
		s.onCohortOp(cohortOpSnapshot)
	}

	grouped, err := s.scanLiveTechAccounts(ctx)
	if err != nil {
		return CohortSnapshotResult{}, err
	}

	writeNow := s.now().UTC()
	identities := slices.Sorted(maps.Keys(grouped))
	models := make([]mongo.WriteModel, 0, min(len(identities), MaxBatchEntries))
	for _, id := range identities {
		spaceIds := grouped[id]
		slices.Sort(spaceIds)
		spaceIds = slices.Compact(spaceIds)
		models = append(models, mongo.NewUpdateOneModel().
			SetFilter(bson.D{{Key: "_id", Value: id}}).
			SetUpdate(bson.D{{Key: "$set", Value: bson.D{
				{Key: "spaceIds", Value: spaceIds},
				{Key: "createdAt", Value: writeNow},
			}}}).
			SetUpsert(true),
		)
		if len(models) == MaxBatchEntries {
			if err = s.refreshCohortLock(ctx, token); err != nil {
				return CohortSnapshotResult{}, err
			}
			if _, err = cohortColl.BulkWrite(ctx, models); err != nil {
				return CohortSnapshotResult{}, err
			}
			models = models[:0]
		}
	}
	if len(models) > 0 {
		if err = s.refreshCohortLock(ctx, token); err != nil {
			return CohortSnapshotResult{}, err
		}
		if _, err = cohortColl.BulkWrite(ctx, models); err != nil {
			return CohortSnapshotResult{}, err
		}
	}

	finishNow := s.now().UTC()
	updRes, err := cohortColl.UpdateOne(
		ctx,
		bson.D{
			{Key: "_id", Value: cohortMetaId},
			{Key: "lockOwner", Value: token},
		},
		bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "frozen", Value: true},
				{Key: "frozenAt", Value: finishNow},
				{Key: "activeOp", Value: ""},
				{Key: "lockOwner", Value: ""},
				{Key: "updatedAt", Value: finishNow},
			}},
			{Key: "$unset", Value: bson.D{
				{Key: "lockExpiresAt", Value: ""},
			}},
		},
	)
	if err != nil {
		return CohortSnapshotResult{}, err
	}
	if updRes.MatchedCount == 0 {
		return CohortSnapshotResult{}, ErrCohortInProgress
	}
	released = true

	return CohortSnapshotResult{
		Accounts:      len(identities),
		AlreadyFrozen: false,
	}, nil
}

func (s *syncGrants) CohortGrant(ctx context.Context, validUntil uint64) (applied int, err error) {
	if validUntil == 0 {
		return 0, errors.New("validUntil must be > 0")
	}
	now := s.now().UTC()
	meta, exists, err := s.readCohortMeta(ctx)
	if err != nil {
		return 0, err
	}
	if !exists || !meta.Frozen {
		return 0, ErrCohortNotFrozen
	}
	if meta.ActiveOp != "" && now.Before(meta.LockExpiresAt) {
		return 0, ErrCohortInProgress
	}

	token := newCohortLockOwner()
	acquired, err := s.acquireCohortLock(ctx, cohortOpGrant, token, true)
	if err != nil {
		return 0, err
	}
	if !acquired {
		latest, latestExists, readErr := s.readCohortMeta(ctx)
		if readErr != nil {
			return 0, readErr
		}
		if !latestExists || !latest.Frozen {
			return 0, ErrCohortNotFrozen
		}
		return 0, ErrCohortInProgress
	}

	released := false
	defer func() {
		if !released {
			s.releaseCohortLock(context.WithoutCancel(ctx), token)
		}
	}()

	if s.onCohortOp != nil {
		s.onCohortOp(cohortOpGrant)
	}

	targetGrants := []*authproto.Grant{{
		Perms: []authproto.Permission{
			authproto.Permission_SyncWrite,
			authproto.Permission_FileWrite,
		},
		ValidUntil: validUntil,
		Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
	}}

	cur, err := s.cohortCollection().Find(
		ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: cohortMetaId}}}},
		options.Find().
			SetProjection(bson.D{{Key: "_id", Value: 1}}).
			SetSort(bson.D{{Key: "_id", Value: 1}}),
	)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	chunk := make([]string, 0, cohortApplyChunkSize)
	for cur.Next(ctx) {
		var doc cohortDoc
		if err = cur.Decode(&doc); err != nil {
			return applied, err
		}
		if doc.Identity == "" || doc.Identity == cohortMetaId {
			continue
		}
		chunk = append(chunk, doc.Identity)
		if len(chunk) == cohortApplyChunkSize {
			if err = s.refreshCohortLock(ctx, token); err != nil {
				return applied, err
			}
			n, chunkErr := s.applyCohortChunk(ctx, chunk, targetGrants)
			if chunkErr != nil {
				return applied, chunkErr
			}
			applied += n
			chunk = chunk[:0]
		}
	}
	if err = cur.Err(); err != nil {
		return applied, err
	}
	if len(chunk) > 0 {
		if err = s.refreshCohortLock(ctx, token); err != nil {
			return applied, err
		}
		n, chunkErr := s.applyCohortChunk(ctx, chunk, targetGrants)
		if chunkErr != nil {
			return applied, chunkErr
		}
		applied += n
	}

	finishNow := s.now().UTC()
	updRes, err := s.cohortCollection().UpdateOne(
		ctx,
		bson.D{
			{Key: "_id", Value: cohortMetaId},
			{Key: "lockOwner", Value: token},
		},
		bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "validUntil", Value: int64(validUntil)},
				{Key: "grantedAt", Value: finishNow},
				{Key: "activeOp", Value: ""},
				{Key: "lockOwner", Value: ""},
				{Key: "updatedAt", Value: finishNow},
			}},
			{Key: "$unset", Value: bson.D{
				{Key: "lockExpiresAt", Value: ""},
			}},
		},
	)
	if err != nil {
		return applied, err
	}
	if updRes.MatchedCount == 0 {
		return applied, ErrCohortInProgress
	}
	released = true
	return applied, nil
}

func (s *syncGrants) CohortApply(ctx context.Context, validUntil uint64) (applied int, err error) {
	if validUntil == 0 {
		return 0, errors.New("validUntil must be > 0")
	}
	if _, err = s.CohortSnapshot(ctx); err != nil {
		return 0, err
	}
	return s.CohortGrant(ctx, validUntil)
}

func (s *syncGrants) CohortReconcile(ctx context.Context) (res CohortReconcileResult, err error) {
	cur, err := s.collection().Find(
		ctx,
		bson.D{
			{Key: "source", Value: SourceTransition},
			{Key: "grants.0", Value: bson.D{{Key: "$exists", Value: true}}},
		},
		options.Find().
			SetProjection(bson.D{{Key: "identity", Value: 1}}).
			SetSort(bson.D{{Key: "identity", Value: 1}}),
	)
	if err != nil {
		return CohortReconcileResult{}, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	reconcileChunk := func(ids []string) error {
		res.Checked += len(ids)
		live, liveErr := s.liveTechIdentities(ctx, ids)
		if liveErr != nil {
			return liveErr
		}
		for _, id := range ids {
			if _, ok := live[id]; ok {
				continue
			}
			tombstoned, tombErr := s.tombstoneTransitionGrant(ctx, id)
			if tombErr != nil {
				return tombErr
			}
			if tombstoned {
				res.Tombstoned++
			}
		}
		return nil
	}

	chunk := make([]string, 0, cohortApplyChunkSize)
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return res, err
		}
		if doc.Identity == "" {
			continue
		}
		chunk = append(chunk, doc.Identity)
		if len(chunk) == cohortApplyChunkSize {
			if err = reconcileChunk(chunk); err != nil {
				return res, err
			}
			chunk = chunk[:0]
		}
	}
	if err = cur.Err(); err != nil {
		return res, err
	}
	if len(chunk) > 0 {
		if err = reconcileChunk(chunk); err != nil {
			return res, err
		}
	}
	return res, nil
}

func (s *syncGrants) CohortDrop(ctx context.Context) error {
	now := s.now().UTC()
	meta, exists, err := s.readCohortMeta(ctx)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("refusing to drop %q: %w", s.cohortCollName, ErrCohortMetaMissing)
	}
	if meta.ActiveOp != "" && now.Before(meta.LockExpiresAt) {
		return fmt.Errorf("refusing to drop %q while %s is running: %w", s.cohortCollName, meta.ActiveOp, ErrCohortInProgress)
	}

	token := newCohortLockOwner()
	acquired, err := s.acquireCohortLock(ctx, cohortOpDrop, token, false)
	if err != nil {
		return err
	}
	if !acquired {
		_, latestExists, readErr := s.readCohortMeta(ctx)
		if readErr != nil {
			return readErr
		}
		if !latestExists {
			return fmt.Errorf("refusing to drop %q: %w", s.cohortCollName, ErrCohortMetaMissing)
		}
		return fmt.Errorf("refusing to drop %q: %w", s.cohortCollName, ErrCohortInProgress)
	}

	if s.onCohortOp != nil {
		s.onCohortOp(cohortOpDrop)
	}

	if err = s.cohortCollection().Drop(ctx); err != nil {
		s.releaseCohortLock(context.WithoutCancel(ctx), token)
		return err
	}
	return nil
}

func (s *syncGrants) cohortCollection() *mongo.Collection {
	if s.cohortColl == nil {
		s.cohortColl = s.db.Db().Collection(s.cohortCollName)
	}
	return s.cohortColl
}

func (s *syncGrants) spacesCollection() *mongo.Collection {
	if s.spacesColl == nil {
		s.spacesColl = s.db.Db().Collection(s.spacesCollName)
	}
	return s.spacesColl
}

func (s *syncGrants) readCohortMeta(ctx context.Context) (meta cohortMetaDoc, exists bool, err error) {
	err = s.cohortCollection().FindOne(ctx, bson.D{{Key: "_id", Value: cohortMetaId}}).Decode(&meta)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return cohortMetaDoc{}, false, nil
	}
	if err != nil {
		return cohortMetaDoc{}, false, err
	}
	return meta, true, nil
}

func (s *syncGrants) acquireUnfrozenSnapshotLock(ctx context.Context, token string, now time.Time) (bool, error) {
	var updated cohortMetaDoc
	err := s.cohortCollection().FindOneAndUpdate(
		ctx,
		bson.D{
			{Key: "_id", Value: cohortMetaId},
			{Key: "frozen", Value: false},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "activeOp", Value: ""}},
				bson.D{{Key: "activeOp", Value: bson.D{{Key: "$exists", Value: false}}}},
				bson.D{{Key: "lockExpiresAt", Value: bson.D{{Key: "$lte", Value: now}}}},
			}},
		},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "activeOp", Value: cohortOpSnapshot},
			{Key: "lockOwner", Value: token},
			{Key: "lockExpiresAt", Value: now.Add(cohortLockTTL)},
			{Key: "updatedAt", Value: now},
		}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *syncGrants) acquireCohortLock(ctx context.Context, op, token string, requireFrozen bool) (bool, error) {
	now := s.now().UTC()
	filter := bson.D{
		{Key: "_id", Value: cohortMetaId},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "activeOp", Value: ""}},
			bson.D{{Key: "activeOp", Value: bson.D{{Key: "$exists", Value: false}}}},
			bson.D{{Key: "lockExpiresAt", Value: bson.D{{Key: "$lte", Value: now}}}},
		}},
	}
	if requireFrozen {
		filter = append(filter, bson.E{Key: "frozen", Value: true})
	}
	var updated cohortMetaDoc
	err := s.cohortCollection().FindOneAndUpdate(
		ctx,
		filter,
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "activeOp", Value: op},
			{Key: "lockOwner", Value: token},
			{Key: "lockExpiresAt", Value: now.Add(cohortLockTTL)},
			{Key: "updatedAt", Value: now},
		}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *syncGrants) refreshCohortLock(ctx context.Context, token string) error {
	now := s.now().UTC()
	res, err := s.cohortCollection().UpdateOne(
		ctx,
		bson.D{
			{Key: "_id", Value: cohortMetaId},
			{Key: "lockOwner", Value: token},
		},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "lockExpiresAt", Value: now.Add(cohortLockTTL)},
			{Key: "updatedAt", Value: now},
		}}},
	)
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return ErrCohortInProgress
	}
	return nil
}

func (s *syncGrants) releaseCohortLock(ctx context.Context, token string) {
	now := s.now().UTC()
	_, _ = s.cohortCollection().UpdateOne(
		ctx,
		bson.D{
			{Key: "_id", Value: cohortMetaId},
			{Key: "lockOwner", Value: token},
		},
		bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "activeOp", Value: ""},
				{Key: "lockOwner", Value: ""},
				{Key: "updatedAt", Value: now},
			}},
			{Key: "$unset", Value: bson.D{
				{Key: "lockExpiresAt", Value: ""},
			}},
		},
	)
}

func (s *syncGrants) countCohortAccounts(ctx context.Context) (int, error) {
	n, err := s.cohortCollection().CountDocuments(ctx, bson.D{
		{Key: "_id", Value: bson.D{{Key: "$ne", Value: cohortMetaId}}},
	})
	return int(n), err
}

func (s *syncGrants) scanLiveTechAccounts(ctx context.Context) (map[string][]string, error) {
	cur, err := s.spacesCollection().Find(
		ctx,
		bson.D{
			{Key: "identity", Value: bson.D{{Key: "$exists", Value: true}, {Key: "$ne", Value: ""}}},
			{Key: "status", Value: bson.D{{Key: "$in", Value: []int{
				spacestatus.SpaceStatusCreated,
				spacestatus.SpaceStatusDeletionPending,
			}}}},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "type", Value: spacestatus.SpaceTypeTech}},
				bson.D{{Key: "type", Value: bson.D{{Key: "$exists", Value: false}}}},
			}},
		},
		options.Find().SetProjection(bson.D{
			{Key: "_id", Value: 1},
			{Key: "identity", Value: 1},
		}),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	grouped := make(map[string][]string)
	for cur.Next(ctx) {
		var row spaceIdentityRow
		if err = cur.Decode(&row); err != nil {
			return nil, err
		}
		if row.SpaceId == "" || !IsValidAccountIdentity(row.Identity) {
			continue
		}
		grouped[row.Identity] = append(grouped[row.Identity], row.SpaceId)
	}
	if err = cur.Err(); err != nil {
		return nil, err
	}
	return grouped, nil
}

func (s *syncGrants) liveTechIdentities(ctx context.Context, identities []string) (map[string]struct{}, error) {
	live := make(map[string]struct{}, len(identities))
	if len(identities) == 0 {
		return live, nil
	}
	cur, err := s.spacesCollection().Find(
		ctx,
		bson.D{
			{Key: "identity", Value: bson.D{{Key: "$in", Value: identities}}},
			{Key: "status", Value: bson.D{{Key: "$in", Value: []int{
				spacestatus.SpaceStatusCreated,
				spacestatus.SpaceStatusDeletionPending,
			}}}},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "type", Value: spacestatus.SpaceTypeTech}},
				bson.D{{Key: "type", Value: bson.D{{Key: "$exists", Value: false}}}},
			}},
		},
		options.Find().SetProjection(bson.D{{Key: "identity", Value: 1}}),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()
	for cur.Next(ctx) {
		var row spaceIdentityRow
		if err = cur.Decode(&row); err != nil {
			return nil, err
		}
		if row.Identity != "" {
			live[row.Identity] = struct{}{}
		}
	}
	return live, cur.Err()
}

func (s *syncGrants) otherLiveTechSpaceIds(ctx context.Context, identity, excludedSpaceId string) ([]string, error) {
	cur, err := s.spacesCollection().Find(
		ctx,
		bson.D{
			{Key: "_id", Value: bson.D{{Key: "$ne", Value: excludedSpaceId}}},
			{Key: "identity", Value: identity},
			{Key: "status", Value: bson.D{{Key: "$in", Value: []int{
				spacestatus.SpaceStatusCreated,
				spacestatus.SpaceStatusDeletionPending,
			}}}},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "type", Value: spacestatus.SpaceTypeTech}},
				bson.D{{Key: "type", Value: bson.D{{Key: "$exists", Value: false}}}},
			}},
		},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	var spaceIds []string
	for cur.Next(ctx) {
		var row spaceIdentityRow
		if err = cur.Decode(&row); err != nil {
			return nil, err
		}
		if row.SpaceId != "" {
			spaceIds = append(spaceIds, row.SpaceId)
		}
	}
	if err = cur.Err(); err != nil {
		return nil, err
	}
	slices.Sort(spaceIds)
	return slices.Compact(spaceIds), nil
}

func (s *syncGrants) applyCohortChunk(ctx context.Context, identities []string, targetGrants []*authproto.Grant) (int, error) {
	liveBefore, err := s.liveTechIdentities(ctx, identities)
	if err != nil {
		return 0, err
	}
	liveIds := make([]string, 0, len(identities))
	for _, id := range identities {
		if _, ok := liveBefore[id]; ok {
			liveIds = append(liveIds, id)
			continue
		}
		if _, tombErr := s.tombstoneTransitionGrant(ctx, id); tombErr != nil {
			return 0, tombErr
		}
	}
	if len(liveIds) == 0 {
		return 0, nil
	}

	existing, err := s.findExistingTransitionRows(ctx, liveIds)
	if err != nil {
		return 0, err
	}
	nowMs := uint64(max(1, s.now().UnixMilli()))
	entries := make([]*coordinatorproto.AccountGrantsEntry, len(liveIds))
	for i, id := range liveIds {
		rev := nowMs
		if prev, ok := existing[id]; ok {
			prevRev := uint64(prev.Revision)
			if grantsEqual(prev.toProtoGrants(), targetGrants) {
				rev = prevRev
			} else {
				rev = max(prevRev+1, nowMs)
			}
		}
		entries[i] = &coordinatorproto.AccountGrantsEntry{
			Identity: id,
			Source:   SourceTransition,
			Grants:   targetGrants,
			Revision: rev,
		}
	}

	results, err := s.Set(ctx, entries)
	if err != nil {
		return 0, err
	}

	surviving, err := s.survivingCohortIdentities(ctx, liveIds)
	if err != nil {
		return 0, err
	}
	liveAfter, err := s.liveTechIdentities(ctx, liveIds)
	if err != nil {
		return 0, err
	}

	applied := 0
	for i, res := range results {
		id := liveIds[i]
		_, inCohort := surviving[id]
		_, stillLive := liveAfter[id]
		if !inCohort || !stillLive {
			if _, tombErr := s.tombstoneTransitionGrant(ctx, id); tombErr != nil {
				return applied, tombErr
			}
			continue
		}
		if res.Status != coordinatorproto.AccountGrantsStatus_GrantsApplied {
			return applied, fmt.Errorf("transition grant for %s returned %s", id, res.Status.String())
		}
		applied++
	}
	return applied, nil
}

func (s *syncGrants) findExistingTransitionRows(ctx context.Context, identities []string) (map[string]accountGrantsDoc, error) {
	cur, err := s.collection().Find(ctx, bson.D{
		{Key: "identity", Value: bson.D{{Key: "$in", Value: identities}}},
		{Key: "source", Value: SourceTransition},
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	out := make(map[string]accountGrantsDoc, len(identities))
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return nil, err
		}
		out[doc.Identity] = doc
	}
	return out, cur.Err()
}

func (s *syncGrants) survivingCohortIdentities(ctx context.Context, identities []string) (map[string]struct{}, error) {
	cur, err := s.cohortCollection().Find(
		ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: identities}}}},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	alive := make(map[string]struct{}, len(identities))
	for cur.Next(ctx) {
		var doc cohortDoc
		if err = cur.Decode(&doc); err != nil {
			return nil, err
		}
		alive[doc.Identity] = struct{}{}
	}
	return alive, cur.Err()
}

func (s *syncGrants) removeSpaceTx(txCtx mongo.SessionContext, spaceId string) error {
	if spaceId == "" {
		return nil
	}
	cohortColl := s.cohortCollection()
	var found cohortDoc
	err := cohortColl.FindOne(txCtx, bson.D{
		{Key: "_id", Value: bson.D{{Key: "$ne", Value: cohortMetaId}}},
		{Key: "spaceIds", Value: spaceId},
	}).Decode(&found)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return err
	}

	var updated cohortDoc
	err = cohortColl.FindOneAndUpdate(
		txCtx,
		bson.D{
			{Key: "_id", Value: found.Identity},
			{Key: "spaceIds", Value: spaceId},
		},
		bson.D{{Key: "$pull", Value: bson.D{{Key: "spaceIds", Value: spaceId}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(updated.SpaceIds) > 0 {
		return nil
	}

	otherSpaceIds, err := s.otherLiveTechSpaceIds(txCtx, updated.Identity, spaceId)
	if err != nil {
		return err
	}
	if len(otherSpaceIds) > 0 {
		_, err = cohortColl.UpdateOne(
			txCtx,
			bson.D{{Key: "_id", Value: updated.Identity}},
			bson.D{{Key: "$addToSet", Value: bson.D{
				{Key: "spaceIds", Value: bson.D{{Key: "$each", Value: otherSpaceIds}}},
			}}},
		)
		return err
	}

	if _, err = cohortColl.DeleteOne(txCtx, bson.D{
		{Key: "_id", Value: updated.Identity},
		{Key: "spaceIds", Value: bson.D{{Key: "$size", Value: 0}}},
	}); err != nil {
		return err
	}
	_, err = s.tombstoneTransitionGrant(txCtx, updated.Identity)
	return err
}

func (s *syncGrants) tombstoneTransitionGrant(ctx context.Context, identity string) (bool, error) {
	coll := s.collection()
	filter := bson.D{
		{Key: "identity", Value: identity},
		{Key: "source", Value: SourceTransition},
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var stored accountGrantsDoc
		err := coll.FindOne(ctx, filter).Decode(&stored)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if len(stored.Grants) == 0 {
			db.OnCommit(ctx, func() {
				s.invalidateReceipt(identity)
			})
			return false, nil
		}
		now := s.now().UTC()
		nextRev := max(uint64(stored.Revision)+1, uint64(max(1, now.UnixMilli())))
		res, updErr := coll.UpdateOne(
			ctx,
			bson.D{
				{Key: "identity", Value: identity},
				{Key: "source", Value: SourceTransition},
				{Key: "revision", Value: stored.Revision},
			},
			bson.D{{Key: "$set", Value: bson.D{
				{Key: "grants", Value: []grantDoc{}},
				{Key: "revision", Value: int64(nextRev)},
				{Key: "updatedAt", Value: now},
			}}},
		)
		if updErr != nil {
			return false, updErr
		}
		if res.MatchedCount == 1 {
			db.OnCommit(ctx, func() {
				s.invalidateReceipt(identity)
			})
			return true, nil
		}
	}
}

func newCohortLockOwner() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}
