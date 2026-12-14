package syncgrants

import (
	"context"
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

	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

const (
	cohortMetaId         = "_meta"
	cohortApplyChunkSize = 500
)

// ErrCohortNotFrozen is returned when CohortGrant is called before CohortSnapshot has frozen the cohort.
var ErrCohortNotFrozen = errors.New("transition cohort snapshot has not been frozen")

// CohortSnapshotResult reports the outcome of a CohortSnapshot operation.
type CohortSnapshotResult struct {
	Accounts      int
	AlreadyFrozen bool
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
	frozen, err := s.isCohortFrozen(ctx)
	if err != nil {
		return CohortSnapshotResult{}, err
	}
	if frozen {
		count, countErr := s.countCohortAccounts(ctx)
		if countErr != nil {
			return CohortSnapshotResult{}, countErr
		}
		return CohortSnapshotResult{
			Accounts:      count,
			AlreadyFrozen: true,
		}, nil
	}

	cohortColl := s.cohortCollection()
	_ = cohortColl.Database().CreateCollection(ctx, s.cohortCollName)
	if _, err = cohortColl.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "spaceIds", Value: 1}},
	}); err != nil {
		return CohortSnapshotResult{}, err
	}

	grouped, err := s.scanLiveTechAccounts(ctx)
	if err != nil {
		return CohortSnapshotResult{}, err
	}

	now := s.now().UTC()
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
				{Key: "createdAt", Value: now},
			}}}).
			SetUpsert(true),
		)
		if len(models) == MaxBatchEntries {
			if _, err = cohortColl.BulkWrite(ctx, models); err != nil {
				return CohortSnapshotResult{}, err
			}
			models = models[:0]
		}
	}
	if len(models) > 0 {
		if _, err = cohortColl.BulkWrite(ctx, models); err != nil {
			return CohortSnapshotResult{}, err
		}
	}

	if _, err = cohortColl.UpdateOne(
		ctx,
		bson.D{{Key: "_id", Value: cohortMetaId}},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "frozen", Value: true},
			{Key: "frozenAt", Value: now},
		}}},
		options.Update().SetUpsert(true),
	); err != nil {
		return CohortSnapshotResult{}, err
	}

	return CohortSnapshotResult{
		Accounts:      len(identities),
		AlreadyFrozen: false,
	}, nil
}

func (s *syncGrants) CohortGrant(ctx context.Context, validUntil uint64) (applied int, err error) {
	if validUntil == 0 {
		return 0, errors.New("validUntil must be > 0")
	}
	frozen, err := s.isCohortFrozen(ctx)
	if err != nil {
		return 0, err
	}
	if !frozen {
		return 0, ErrCohortNotFrozen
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
		n, chunkErr := s.applyCohortChunk(ctx, chunk, targetGrants)
		if chunkErr != nil {
			return applied, chunkErr
		}
		applied += n
	}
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

func (s *syncGrants) CohortDrop(ctx context.Context) error {
	return s.cohortCollection().Drop(ctx)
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

func (s *syncGrants) isCohortFrozen(ctx context.Context) (bool, error) {
	err := s.cohortCollection().FindOne(ctx, bson.D{
		{Key: "_id", Value: cohortMetaId},
		{Key: "frozen", Value: true},
	}).Err()
	if err == nil {
		return true, nil
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return false, err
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

func (s *syncGrants) applyCohortChunk(ctx context.Context, identities []string, targetGrants []*authproto.Grant) (int, error) {
	existing, err := s.findExistingTransitionRows(ctx, identities)
	if err != nil {
		return 0, err
	}
	nowMs := uint64(max(1, s.now().UnixMilli()))
	entries := make([]*coordinatorproto.AccountGrantsEntry, len(identities))
	for i, id := range identities {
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

	surviving, err := s.survivingCohortIdentities(ctx, identities)
	if err != nil {
		return 0, err
	}

	applied := 0
	for i, res := range results {
		id := identities[i]
		if _, alive := surviving[id]; !alive {
			if tombErr := s.tombstoneTransitionGrant(ctx, id); tombErr != nil {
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

	if _, err = cohortColl.DeleteOne(txCtx, bson.D{
		{Key: "_id", Value: updated.Identity},
		{Key: "spaceIds", Value: bson.D{{Key: "$size", Value: 0}}},
	}); err != nil {
		return err
	}
	return s.tombstoneTransitionGrant(txCtx, updated.Identity)
}

func (s *syncGrants) tombstoneTransitionGrant(ctx context.Context, identity string) error {
	coll := s.collection()
	filter := bson.D{
		{Key: "identity", Value: identity},
		{Key: "source", Value: SourceTransition},
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var stored accountGrantsDoc
		err := coll.FindOne(ctx, filter).Decode(&stored)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}
		if err != nil {
			return err
		}
		if len(stored.Grants) == 0 {
			s.invalidateReceipt(identity)
			return nil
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
			return updErr
		}
		if res.MatchedCount == 1 {
			s.invalidateReceipt(identity)
			return nil
		}
	}
}
