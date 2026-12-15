package syncgrants

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/deletionlog"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
	"github.com/anyproto/any-sync-coordinator/spacestatus/mock_spacestatus"
)

type realSpaceStatusConfig struct {
	testAppConfig
	spaceStatus spacestatus.Config
}

func (c *realSpaceStatusConfig) GetSpaceStatus() spacestatus.Config {
	return c.spaceStatus
}

func TestCohort_SnapshotFreezeApplyAndRerun(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
	spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)

	createdTech := newAccountIdentity(t)
	pendingTech := newAccountIdentity(t)
	legacyUntyped := newAccountIdentity(t)
	multiTech := newAccountIdentity(t)
	deletedTech := newAccountIdentity(t)
	deletedLegacy := newAccountIdentity(t)
	regularOnly := newAccountIdentity(t)
	personalOnly := newAccountIdentity(t)
	lateAccount := newAccountIdentity(t)

	_, err := spacesColl.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "sp.created"}, {Key: "identity", Value: createdTech}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "sp.pending"}, {Key: "identity", Value: pendingTech}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusDeletionPending}},
		// Legacy row without type field:
		bson.D{{Key: "_id", Value: "sp.legacy"}, {Key: "identity", Value: legacyUntyped}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		// Two tech/legacy spaces belonging to one identity:
		bson.D{{Key: "_id", Value: "sp.multi.2"}, {Key: "identity", Value: multiTech}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "sp.multi.1"}, {Key: "identity", Value: multiTech}, {Key: "status", Value: spacestatus.SpaceStatusDeletionPending}},
		// Excluded rows:
		bson.D{{Key: "_id", Value: "sp.del.tech"}, {Key: "identity", Value: deletedTech}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusDeleted}},
		bson.D{{Key: "_id", Value: "sp.del.legacy"}, {Key: "identity", Value: deletedLegacy}, {Key: "status", Value: spacestatus.SpaceStatusDeleted}},
		bson.D{{Key: "_id", Value: "sp.regular"}, {Key: "identity", Value: regularOnly}, {Key: "type", Value: spacestatus.SpaceTypeRegular}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "sp.personal"}, {Key: "identity", Value: personalOnly}, {Key: "type", Value: spacestatus.SpaceTypePersonal}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
	})
	require.NoError(t, err)

	// CohortGrant before CohortSnapshot fails closed.
	_, err = fx.CohortGrant(ctx, 1800000000, false)
	require.ErrorIs(t, err, ErrCohortNotFrozen)

	// Initial snapshot captures exactly the 4 live/pending tech accounts.
	snap1, err := fx.CohortSnapshot(ctx)
	require.NoError(t, err)
	assert.False(t, snap1.AlreadyFrozen)
	assert.Equal(t, 4, snap1.Accounts)

	// Verify multiTech grouped both spaceIds in sorted order.
	var multiDoc cohortDoc
	err = fx.db.Db().Collection(defaultCohortCollName).FindOne(ctx, bson.D{{Key: "_id", Value: multiTech}}).Decode(&multiDoc)
	require.NoError(t, err)
	assert.Equal(t, []string{"sp.multi.1", "sp.multi.2"}, multiDoc.SpaceIds)

	// New account signs up AFTER snapshot was frozen.
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "sp.late"},
		{Key: "identity", Value: lateAccount},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	// Rerun CohortSnapshot and CohortApply: must NOT rescan spaces or add lateAccount!
	snap2, err := fx.CohortSnapshot(ctx)
	require.NoError(t, err)
	assert.True(t, snap2.AlreadyFrozen)
	assert.Equal(t, 4, snap2.Accounts)

	date1 := uint64(time.Now().Add(24 * time.Hour).Unix())
	applied, err := fx.CohortApply(ctx, date1, false)
	require.NoError(t, err)
	assert.Equal(t, 4, applied)

	for _, included := range []string{createdTech, pendingTech, legacyUntyped, multiTech} {
		rows, getErr := fx.Get(ctx, included)
		require.NoError(t, getErr)
		require.Len(t, rows, 1)
		assert.Equal(t, SourceTransition, rows[0].Source)
		require.Len(t, rows[0].Grants, 1)
		assert.Equal(t, []authproto.Permission{authproto.Permission_SyncWrite, authproto.Permission_FileWrite}, rows[0].Grants[0].Perms)
		assert.True(t, rows[0].Grants[0].GetAllSpaces())
		assert.Equal(t, date1, rows[0].Grants[0].ValidUntil)
	}
	for _, excluded := range []string{deletedTech, deletedLegacy, regularOnly, personalOnly, lateAccount} {
		rows, getErr := fx.Get(ctx, excluded)
		require.NoError(t, getErr)
		assert.Empty(t, rows, "excluded identity %s must not get transition grant", excluded)
	}

	// Idempotent rerun with same date1 keeps the same revision.
	beforeRows, err := fx.Get(ctx, createdTech)
	require.NoError(t, err)
	rev1 := beforeRows[0].Revision

	applied, err = fx.CohortApply(ctx, date1, false)
	require.NoError(t, err)
	assert.Equal(t, 4, applied)
	sameRows, err := fx.Get(ctx, createdTech)
	require.NoError(t, err)
	assert.Equal(t, rev1, sameRows[0].Revision)

	// Rerun with updated date2 without force fails with ErrCohortValidUntilMismatch; force overrides and updates validUntil.
	date2 := date1 + 7*24*3600
	_, err = fx.CohortApply(ctx, date2, false)
	require.ErrorIs(t, err, ErrCohortValidUntilMismatch)

	applied, err = fx.CohortApply(ctx, date2, true)
	require.NoError(t, err)
	assert.Equal(t, 4, applied)
	updatedRows, err := fx.Get(ctx, createdTech)
	require.NoError(t, err)
	assert.Greater(t, updatedRows[0].Revision, rev1)
	assert.Equal(t, date2, updatedRows[0].Grants[0].ValidUntil)

	// Verify _meta recorded validUntil after CohortApply.
	var meta cohortMetaDoc
	err = fx.db.Db().Collection(defaultCohortCollName).FindOne(ctx, bson.D{{Key: "_id", Value: cohortMetaId}}).Decode(&meta)
	require.NoError(t, err)
	assert.True(t, meta.Frozen)
	assert.Empty(t, meta.ActiveOp)
	assert.Equal(t, int64(date2), meta.ValidUntil)
}

func TestCohort_SpaceRemoveHookTombstonesAndDrop(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)

	dbName := fmt.Sprintf("coordinator_unittest_cohort_hook_%d", time.Now().UnixNano())
	appCfg := &testAppConfig{
		mongo: db.Mongo{
			Connect:  "mongodb://localhost:27017",
			Database: dbName,
		},
		syncGrants: Config{
			Mode:        ModeGrants,
			Enforced:    true,
			ReceiptRate: 100,
		},
	}
	database := db.New()
	m := metric.New()
	sg := New()
	mockSS := mock_spacestatus.NewMockSpaceStatus(ctrl)

	var removeHook func(txCtx mongo.SessionContext, spaceId string) error
	mockSS.EXPECT().Name().Return(spacestatus.CName).AnyTimes()
	mockSS.EXPECT().Init(gomock.Any()).Return(nil)
	mockSS.EXPECT().Run(gomock.Any()).Return(nil)
	mockSS.EXPECT().Close(gomock.Any()).Return(nil)
	mockSS.EXPECT().RegisterSpaceRemoveHook(gomock.Any()).Do(func(fn func(mongo.SessionContext, string) error) {
		removeHook = fn
	})

	a := new(app.App)
	a.Register(appCfg).Register(database).Register(m).Register(mockSS).Register(sg)
	require.NoError(t, a.Start(ctx))
	t.Cleanup(func() {
		require.NoError(t, a.Close(ctx))
		require.NoError(t, database.Db().Drop(ctx))
	})
	require.NotNil(t, removeHook)

	netKey, netPub := newKeyPair(t)
	_, alicePub := newKeyPair(t)
	_, bobPub := newKeyPair(t)
	alice := alicePub.Account()
	bob := bobPub.Account()

	carol := newAccountIdentity(t)

	spacesColl := database.Db().Collection(spacestatus.DefaultSpacesCollName)
	_, err := spacesColl.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "tech.alice"}, {Key: "identity", Value: alice}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "tech.bob.1"}, {Key: "identity", Value: bob}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "tech.bob.2"}, {Key: "identity", Value: bob}, {Key: "status", Value: spacestatus.SpaceStatusDeletionPending}},
		// Carol has [legacy, tech] snapshotted; legacy will be marked deleted before removeSpaceTx runs on tech.
		bson.D{{Key: "_id", Value: "legacy.carol"}, {Key: "identity", Value: carol}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "tech.carol"}, {Key: "identity", Value: carol}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
	})
	require.NoError(t, err)

	exp := uint64(time.Now().Add(24 * time.Hour).Unix())
	applied, err := sg.CohortApply(ctx, exp, false)
	require.NoError(t, err)
	assert.Equal(t, 3, applied)

	// Warm alice's receipt cache before deletion.
	rBefore, err := sg.IssueReceipt(ctx, netKey, alicePub)
	require.NoError(t, err)
	pBefore, err := auth.VerifyReceipt(netPub.Network(), rBefore.Receipt)
	require.NoError(t, err)
	require.Len(t, pBefore.Grants, 1)

	// Final deletion of a space marks status=SpaceStatusDeleted in spaces before invoking spaceRemoveHooks inside db.Tx.
	finalizeDeleteTx := func(spaceId string) error {
		return database.Tx(ctx, func(txCtx mongo.SessionContext) error {
			if _, updErr := spacesColl.UpdateOne(
				txCtx,
				bson.D{{Key: "_id", Value: spaceId}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
			); updErr != nil {
				return updErr
			}
			return removeHook(txCtx, spaceId)
		})
	}

	// Aborted transaction must NOT invalidate alice's cached receipt or commit tombstone.
	err = database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		if _, updErr := spacesColl.UpdateOne(
			txCtx,
			bson.D{{Key: "_id", Value: "tech.alice"}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
		); updErr != nil {
			return updErr
		}
		if hookErr := removeHook(txCtx, "tech.alice"); hookErr != nil {
			return hookErr
		}
		// Inside uncommitted tx, cached receipt is still present.
		rMidTx, issueErr := sg.IssueReceipt(ctx, netKey, alicePub)
		if issueErr != nil {
			return issueErr
		}
		assert.Equal(t, rBefore.Receipt, rMidTx.Receipt)
		return assert.AnError
	})
	require.ErrorIs(t, err, assert.AnError)

	rAfterAbort, err := sg.IssueReceipt(ctx, netKey, alicePub)
	require.NoError(t, err)
	assert.Equal(t, rBefore.Receipt, rAfterAbort.Receipt)

	// Committed final deletion removes alice from cohort, tombstones transition grant, and invalidates cached receipt post-commit.
	require.NoError(t, finalizeDeleteTx("tech.alice"))

	aliceRows, err := sg.Get(ctx, alice)
	require.NoError(t, err)
	require.Len(t, aliceRows, 1)
	assert.Equal(t, SourceTransition, aliceRows[0].Source)
	assert.Empty(t, aliceRows[0].Grants)
	require.ErrorIs(t, sg.CheckWrite(ctx, alice, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)

	rAfter, err := sg.IssueReceipt(ctx, netKey, alicePub)
	require.NoError(t, err)
	pAfter, err := auth.VerifyReceipt(netPub.Network(), rAfter.Receipt)
	require.NoError(t, err)
	assert.Empty(t, pAfter.Grants)

	// Bob has two tech spaces: deleting tech.bob.1 keeps Bob in cohort until tech.bob.2 is deleted.
	require.NoError(t, finalizeDeleteTx("tech.bob.1"))
	require.NoError(t, sg.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable))

	// If another live tech-like space exists in spaces when the snapshotted list empties, Bob is not tombstoned until it too is deleted.
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "tech.bob.extra"},
		{Key: "identity", Value: bob},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	require.NoError(t, finalizeDeleteTx("tech.bob.2"))
	require.NoError(t, sg.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable))

	require.NoError(t, finalizeDeleteTx("tech.bob.extra"))
	require.ErrorIs(t, sg.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)

	// Regression: Carol was snapshotted with [legacy.carol, tech.carol], and legacy.carol was already deleted
	// in spaces before the hook coordinator deployed. Deleting tech.carol recomputes live tech spaces (0 left),
	// deletes Carol's cohort doc, and tombstones her transition grant.
	_, err = spacesColl.UpdateOne(
		ctx,
		bson.D{{Key: "_id", Value: "legacy.carol"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
	)
	require.NoError(t, err)
	require.NoError(t, finalizeDeleteTx("tech.carol"))
	require.ErrorIs(t, sg.CheckWrite(ctx, carol, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)
	carolCohortCount, err := database.Db().Collection(defaultCohortCollName).CountDocuments(ctx, bson.D{{Key: "_id", Value: carol}})
	require.NoError(t, err)
	assert.Zero(t, carolCohortCount)

	// Now 0 accounts remain in the cohort, yet sentinel _meta keeps it frozen so a rerun NEVER rescans spaces!
	late := newAccountIdentity(t)
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "tech.late"},
		{Key: "identity", Value: late},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	applied, err = sg.CohortApply(ctx, exp+3600, true)
	require.NoError(t, err)
	assert.Zero(t, applied)
	lateRows, err := sg.Get(ctx, late)
	require.NoError(t, err)
	assert.Empty(t, lateRows)

	// CohortDrop drops the collection and sentinel cleanly, and subsequent space-remove tx hooks remain no-ops.
	require.NoError(t, sg.CohortDrop(ctx))
	_, err = sg.CohortGrant(ctx, exp+3600, false)
	require.ErrorIs(t, err, ErrCohortNotFrozen)

	require.NoError(t, database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return removeHook(txCtx, "nonexistent.space")
	}))
}

func TestCohort_RealSpaceStatusDeleterIntegration(t *testing.T) {
	ctx := context.Background()
	dbName := fmt.Sprintf("coordinator_unittest_cohort_realss_%d", time.Now().UnixNano())
	cfg := &realSpaceStatusConfig{
		testAppConfig: testAppConfig{
			mongo: db.Mongo{
				Connect:  "mongodb://localhost:27017",
				Database: dbName,
			},
			syncGrants: Config{
				Mode:     ModeGrants,
				Enforced: true,
			},
		},
		spaceStatus: spacestatus.Config{
			RunSeconds:         1,
			DeletionPeriodDays: 1,
		},
	}

	database := db.New()
	delLog := deletionlog.New()
	ss := spacestatus.New()
	sg := New()

	a := new(app.App)
	a.Register(cfg).Register(database).Register(delLog).Register(ss).Register(sg)
	require.NoError(t, a.Start(ctx))
	t.Cleanup(func() {
		require.NoError(t, a.Close(ctx))
		require.NoError(t, database.Db().Drop(ctx))
	})

	_, alicePub := newKeyPair(t)
	alice := alicePub.Account()
	require.NoError(t, ss.NewStatus(ctx, "tech.real.alice", alicePub, spacestatus.SpaceTypeTech, "", false))

	exp := uint64(time.Now().Add(24 * time.Hour).Unix())
	applied, err := sg.CohortApply(ctx, exp, false)
	require.NoError(t, err)
	assert.Equal(t, 1, applied)
	require.NoError(t, sg.CheckWrite(ctx, alice, "any.space", OpSpaceMakeShareable))

	// Move alice's tech space to pending deletion with an expired toBeDeletedTimestamp so SpaceDeleter finalizes it.
	past := time.Now().Add(-time.Minute).Unix()
	_, err = database.Db().Collection(spacestatus.DefaultSpacesCollName).UpdateOne(
		ctx,
		bson.D{{Key: "_id", Value: "tech.real.alice"}},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "status", Value: spacestatus.SpaceStatusDeletionPending},
			{Key: "deletionTimestamp", Value: past},
			{Key: "toBeDeletedTimestamp", Value: past},
		}}},
	)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		st, stErr := ss.Status(ctx, "tech.real.alice")
		return stErr == nil && st.Status == spacestatus.SpaceStatusDeleted
	}, 5*time.Second, 100*time.Millisecond)

	// Final deletion hook removed alice from accountGrantsCohort and tombstoned her transition grant.
	require.ErrorIs(t, sg.CheckWrite(ctx, alice, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)
	rows, err := sg.Get(ctx, alice)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Empty(t, rows[0].Grants)
}

func TestCohort_DeletedBetweenFreezeAndGrantReconcileAndMetaCoordination(t *testing.T) {
	ctx := context.Background()

	t.Run("deleted accounts between snapshot and grant are skipped or tombstoned and reconcile sweeps post-drop", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)

		alice := newAccountIdentity(t)
		bob := newAccountIdentity(t)
		carol := newAccountIdentity(t)

		_, err := spacesColl.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "tech.alice"}, {Key: "identity", Value: alice}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
			bson.D{{Key: "_id", Value: "tech.bob"}, {Key: "identity", Value: bob}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
			bson.D{{Key: "_id", Value: "tech.carol"}, {Key: "identity", Value: carol}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		})
		require.NoError(t, err)

		snap, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.Equal(t, 3, snap.Accounts)

		// Alice's tech space is deleted BEFORE the first CohortGrant (without removeSpaceTx firing).
		_, err = spacesColl.UpdateOne(ctx,
			bson.D{{Key: "_id", Value: "tech.alice"}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
		)
		require.NoError(t, err)

		exp := uint64(time.Now().Add(24 * time.Hour).Unix())
		applied, err := fx.CohortGrant(ctx, exp, false)
		require.NoError(t, err)
		assert.Equal(t, 2, applied)

		aliceRows, err := fx.Get(ctx, alice)
		require.NoError(t, err)
		assert.Empty(t, aliceRows, "deleted alice must be skipped by CohortGrant")

		// Now Bob's tech space is deleted AFTER Bob already received a transition grant; re-running CohortGrant tombstones Bob.
		_, err = spacesColl.UpdateOne(ctx,
			bson.D{{Key: "_id", Value: "tech.bob"}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
		)
		require.NoError(t, err)

		applied, err = fx.CohortGrant(ctx, exp, false)
		require.NoError(t, err)
		assert.Equal(t, 1, applied)

		bobRows, err := fx.Get(ctx, bob)
		require.NoError(t, err)
		require.Len(t, bobRows, 1)
		assert.Empty(t, bobRows[0].Grants, "deleted bob must have existing transition grant tombstoned")

		// Drop the cohort collection, then delete Carol's tech space and run CohortReconcile.
		require.NoError(t, fx.CohortDrop(ctx))
		_, err = spacesColl.UpdateOne(ctx,
			bson.D{{Key: "_id", Value: "tech.carol"}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
		)
		require.NoError(t, err)

		rec, err := fx.CohortReconcile(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, rec.Checked)
		assert.Equal(t, 1, rec.Tombstoned)

		carolRows, err := fx.Get(ctx, carol)
		require.NoError(t, err)
		require.Len(t, carolRows, 1)
		assert.Empty(t, carolRows[0].Grants)

		// Second reconcile sees 0 active transition grants left.
		rec2, err := fx.CohortReconcile(ctx)
		require.NoError(t, err)
		assert.Zero(t, rec2.Checked)
		assert.Zero(t, rec2.Tombstoned)
	})

	t.Run("CohortDrop refuses missing _meta, partial snapshot cleans up on retry, and _meta lock prevents collisions", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		cohortColl := fx.db.Db().Collection(defaultCohortCollName)
		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)

		// 1. CohortDrop on empty/missing _meta refuses with ErrCohortMetaMissing.
		require.ErrorIs(t, fx.CohortDrop(ctx), ErrCohortMetaMissing)

		// Non-cohort collection containing documents without _meta is protected from both CohortDrop and CohortSnapshot.
		_, err := cohortColl.InsertOne(ctx, bson.D{{Key: "_id", Value: "precious.doc"}, {Key: "data", Value: "keep"}})
		require.NoError(t, err)
		require.ErrorIs(t, fx.CohortDrop(ctx), ErrCohortMetaMissing)
		_, err = fx.CohortSnapshot(ctx)
		require.ErrorContains(t, err, "without _meta sentinel")
		n, err := cohortColl.CountDocuments(ctx, bson.D{{Key: "_id", Value: "precious.doc"}})
		require.NoError(t, err)
		assert.Equal(t, int64(1), n)
		require.NoError(t, cohortColl.Drop(ctx))

		// 2. Partial unfrozen snapshot rows are cleaned on retry before freeze.
		staleAccount := newAccountIdentity(t)
		liveAccount := newAccountIdentity(t)
		_, err = cohortColl.InsertMany(ctx, []any{
			cohortMetaDoc{Id: cohortMetaId, Frozen: false, UpdatedAt: time.Now().UTC()},
			cohortDoc{Identity: staleAccount, SpaceIds: []string{"sp.stale"}, CreatedAt: time.Now().UTC()},
		})
		require.NoError(t, err)
		_, err = spacesColl.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "tech.live"},
			{Key: "identity", Value: liveAccount},
			{Key: "type", Value: spacestatus.SpaceTypeTech},
			{Key: "status", Value: spacestatus.SpaceStatusCreated},
		})
		require.NoError(t, err)

		snap, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.False(t, snap.AlreadyFrozen)
		assert.Equal(t, 1, snap.Accounts)
		staleCount, err := cohortColl.CountDocuments(ctx, bson.D{{Key: "_id", Value: staleAccount}})
		require.NoError(t, err)
		assert.Zero(t, staleCount, "stale partial snapshot row must be cleaned before freeze")

		// 3. Concurrent CohortGrant / CohortDrop collision is rejected while CohortGrant holds _meta lock.
		sg := fx.SyncGrants.(*syncGrants)
		inGrant := make(chan struct{})
		releaseGrant := make(chan struct{})
		sg.onCohortOp = func(op string) {
			if op == cohortOpGrant {
				close(inGrant)
				<-releaseGrant
			}
		}

		exp := uint64(time.Now().Add(24 * time.Hour).Unix())
		grantErrCh := make(chan error, 1)
		go func() {
			_, gErr := fx.CohortGrant(ctx, exp, false)
			grantErrCh <- gErr
		}()

		<-inGrant
		sg.onCohortOp = nil

		_, err = fx.CohortGrant(ctx, exp+3600, true)
		require.ErrorIs(t, err, ErrCohortInProgress)
		require.ErrorIs(t, fx.CohortDrop(ctx), ErrCohortInProgress)
		_, err = fx.CohortReconcile(ctx)
		require.ErrorIs(t, err, ErrCohortInProgress)

		close(releaseGrant)
		require.NoError(t, <-grantErrCh)

		// Once CohortGrant finishes and releases lock, CohortDrop succeeds.
		require.NoError(t, fx.CohortDrop(ctx))
	})

	t.Run("stalled snapshot or grant past _meta lease expiry aborts db.Tx without erasing frozen rows or overwriting grants", func(t *testing.T) {
		baseUnix := int64(1800000000)
		var nowUnix atomic.Int64
		nowUnix.Store(baseUnix)

		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		sg := fx.SyncGrants.(*syncGrants)
		sg.now = func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }

		cohortColl := fx.db.Db().Collection(defaultCohortCollName)
		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)

		liveAccount := newAccountIdentity(t)
		_, err := cohortColl.InsertOne(ctx, cohortMetaDoc{
			Id:        cohortMetaId,
			Frozen:    false,
			UpdatedAt: sg.now(),
		})
		require.NoError(t, err)
		_, err = spacesColl.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "tech.live"},
			{Key: "identity", Value: liveAccount},
			{Key: "type", Value: spacestatus.SpaceTypeTech},
			{Key: "status", Value: spacestatus.SpaceStatusCreated},
		})
		require.NoError(t, err)

		// 1. Stalled CohortSnapshot Run A pauses right after acquiring unfrozen lock (before DeleteMany + BulkWrite).
		inSnapA := make(chan struct{})
		releaseSnapA := make(chan struct{})
		var snapCalls atomic.Int32
		sg.onCohortOp = func(op string) {
			if op == cohortOpSnapshot && snapCalls.Add(1) == 1 {
				close(inSnapA)
				<-releaseSnapA
			}
		}

		snapAErr := make(chan error, 1)
		go func() {
			_, sErr := fx.CohortSnapshot(ctx)
			snapAErr <- sErr
		}()
		<-inSnapA

		// Advance clock 16m past Run A's 15m lease; Run B takes over and freezes the cohort.
		nowUnix.Add(16 * 60)
		snapB, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.False(t, snapB.AlreadyFrozen)
		assert.Equal(t, 1, snapB.Accounts)

		// Unblock Run A: its unfrozen DeleteMany db.Tx sees lockOwner/frozen mismatch and aborts without deleting frozen rows!
		close(releaseSnapA)
		require.ErrorIs(t, <-snapAErr, ErrCohortInProgress)
		sg.onCohortOp = nil

		frozenCount, err := cohortColl.CountDocuments(ctx, bson.D{{Key: "_id", Value: liveAccount}})
		require.NoError(t, err)
		assert.Equal(t, int64(1), frozenCount, "stalled snapshot run must not erase frozen cohort rows")

		// 2. Stalled CohortGrant Run A pauses right after acquiring grant lock (validUntil = exp1).
		exp1 := uint64(baseUnix + 86400)
		exp2 := uint64(baseUnix + 2*86400)
		inGrantA := make(chan struct{})
		releaseGrantA := make(chan struct{})
		var grantCalls atomic.Int32
		sg.onCohortOp = func(op string) {
			if op == cohortOpGrant && grantCalls.Add(1) == 1 {
				close(inGrantA)
				<-releaseGrantA
			}
		}

		grantAErr := make(chan error, 1)
		go func() {
			_, gErr := fx.CohortGrant(ctx, exp1, false)
			grantAErr <- gErr
		}()
		<-inGrantA

		// Advance clock 16m past Run A's lease; Run B takes over with force=true and applies exp2.
		nowUnix.Add(16 * 60)
		_, err = fx.CohortGrant(ctx, exp2, false)
		require.ErrorIs(t, err, ErrCohortValidUntilMismatch)
		appliedB, err := fx.CohortGrant(ctx, exp2, true)
		require.NoError(t, err)
		assert.Equal(t, 1, appliedB)

		// Unblock Run A: its chunk db.Tx checks _meta.lockOwner and aborts with ErrCohortInProgress without overwriting exp2!
		close(releaseGrantA)
		require.ErrorIs(t, <-grantAErr, ErrCohortInProgress)
		sg.onCohortOp = nil

		rows, err := fx.Get(ctx, liveAccount)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Len(t, rows[0].Grants, 1)
		assert.Equal(t, exp2, rows[0].Grants[0].ValidUntil, "stalled grant run must not overwrite newer run's chunk")
	})

	t.Run("CohortReconcile skips expired transition grants and CAS revision avoids clobbering concurrent updates", func(t *testing.T) {
		baseUnix := int64(1800000000)
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		sg := fx.SyncGrants.(*syncGrants)
		sg.now = func() time.Time { return time.Unix(baseUnix, 0).UTC() }

		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)
		expiredAcc := newAccountIdentity(t)
		activeDeadAcc := newAccountIdentity(t)
		activeLiveAcc := newAccountIdentity(t)
		concurrentAcc := newAccountIdentity(t)

		_, err := spacesColl.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "tech.expired"}, {Key: "identity", Value: expiredAcc}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusDeleted}},
			bson.D{{Key: "_id", Value: "tech.dead"}, {Key: "identity", Value: activeDeadAcc}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusDeleted}},
			bson.D{{Key: "_id", Value: "tech.live"}, {Key: "identity", Value: activeLiveAcc}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		})
		require.NoError(t, err)

		_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{
			{Identity: expiredAcc, Source: SourceTransition, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(uint64(baseUnix))}},
			{Identity: activeDeadAcc, Source: SourceTransition, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))}},
			{Identity: activeLiveAcc, Source: SourceTransition, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))}},
			{Identity: concurrentAcc, Source: SourceTransition, Revision: 5, Grants: []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))}},
		})
		require.NoError(t, err)

		// CAS tombstone at stale expected revision 4 leaves revision 5 intact.
		tombstoned, err := sg.tombstoneTransitionGrantAtRev(ctx, concurrentAcc, 4, baseUnix)
		require.NoError(t, err)
		assert.False(t, tombstoned)
		concRows, err := fx.Get(ctx, concurrentAcc)
		require.NoError(t, err)
		require.Len(t, concRows, 1)
		assert.Equal(t, uint64(5), concRows[0].Revision)
		require.Len(t, concRows[0].Grants, 1)

		// CohortReconcile skips expiredAcc (validUntil <= now), checks the 3 unexpired accounts,
		// tombstones activeDeadAcc and concurrentAcc (no live tech spaces), and keeps activeLiveAcc.
		rec, err := fx.CohortReconcile(ctx)
		require.NoError(t, err)
		assert.Equal(t, 3, rec.Checked)
		assert.Equal(t, 2, rec.Tombstoned)

		expiredRows, err := fx.Get(ctx, expiredAcc)
		require.NoError(t, err)
		require.Len(t, expiredRows, 1)
		assert.Equal(t, uint64(1), expiredRows[0].Revision, "already-expired transition row must be skipped untouched")
	})

	t.Run("concurrent removeSpaceTx conflicts with CohortGrant chunk tx so deleted account never keeps transition grant", func(t *testing.T) {
		baseUnix := int64(1800000000)
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		sg := fx.SyncGrants.(*syncGrants)
		// Keep clock frozen to also verify $inc grantSeq produces a real WiredTiger document mutation.
		sg.now = func() time.Time { return time.Unix(baseUnix, 0).UTC() }

		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)
		alice := newAccountIdentity(t)
		bob := newAccountIdentity(t)
		_, err := spacesColl.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "tech.alice"}, {Key: "identity", Value: alice}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
			bson.D{{Key: "_id", Value: "tech.bob"}, {Key: "identity", Value: bob}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		})
		require.NoError(t, err)

		snap, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.Equal(t, 2, snap.Accounts)

		inChunk := make(chan struct{})
		releaseChunk := make(chan struct{})
		var chunkAttempts atomic.Int32
		sg.onApplyCohortChunk = func() {
			if chunkAttempts.Add(1) == 1 {
				close(inChunk)
				<-releaseChunk
			}
		}

		exp := uint64(baseUnix + 86400)
		type grantOut struct {
			err     error
			applied int
		}
		grantResCh := make(chan grantOut, 1)
		go func() {
			n, gErr := fx.CohortGrant(ctx, exp, false)
			grantResCh <- grantOut{applied: n, err: gErr}
		}()

		// Wait until CohortGrant chunk tx has already read alice and bob as alive in its snapshot.
		<-inChunk

		// Concurrently delete alice's tech space and remove alice from cohortColl inside db.Tx before CohortGrant writes.
		require.NoError(t, fx.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			if _, updErr := spacesColl.UpdateOne(
				txCtx,
				bson.D{{Key: "_id", Value: "tech.alice"}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
			); updErr != nil {
				return updErr
			}
			return sg.removeSpaceTx(txCtx, "tech.alice")
		}))

		// Unblock CohortGrant: touching cohortColl[alice] triggers WriteConflict -> WithTransaction retries chunk tx
		// on a fresh snapshot where alice is gone, granting only bob!
		close(releaseChunk)
		out := <-grantResCh
		sg.onApplyCohortChunk = nil
		require.NoError(t, out.err)
		assert.Equal(t, 1, out.applied)
		assert.GreaterOrEqual(t, chunkAttempts.Load(), int32(2), "grant chunk tx must retry on WriteConflict")

		aliceRows, err := fx.Get(ctx, alice)
		require.NoError(t, err)
		assert.Empty(t, aliceRows, "concurrently deleted alice must not receive a transition grant")
		require.ErrorIs(t, fx.CheckWrite(ctx, alice, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)
		require.NoError(t, fx.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable))
	})

	t.Run("batched unfrozen snapshot cleanup >1000 rows and stalled CohortDrop re-checks _meta lock before Drop", func(t *testing.T) {
		baseUnix := int64(1800000000)
		var nowUnix atomic.Int64
		nowUnix.Store(baseUnix)

		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		sg := fx.SyncGrants.(*syncGrants)
		sg.now = func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }

		cohortColl := fx.db.Db().Collection(defaultCohortCollName)
		spacesColl := fx.db.Db().Collection(spacestatus.DefaultSpacesCollName)

		// 1. Seed unfrozen _meta + 1,250 partial rows (> MaxBatchEntries = 1,000) and 1 live tech space.
		partialDocs := make([]any, 0, 1251)
		partialDocs = append(partialDocs, cohortMetaDoc{
			Id:        cohortMetaId,
			Frozen:    false,
			UpdatedAt: sg.now(),
		})
		for i := range 1250 {
			partialDocs = append(partialDocs, cohortDoc{
				Identity:  fmt.Sprintf("partial.account.%04d", i),
				SpaceIds:  []string{fmt.Sprintf("sp.partial.%04d", i)},
				CreatedAt: sg.now(),
			})
		}
		_, err := cohortColl.InsertMany(ctx, partialDocs)
		require.NoError(t, err)

		liveAccount := newAccountIdentity(t)
		_, err = spacesColl.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "tech.live.1"},
			{Key: "identity", Value: liveAccount},
			{Key: "type", Value: spacestatus.SpaceTypeTech},
			{Key: "status", Value: spacestatus.SpaceStatusCreated},
		})
		require.NoError(t, err)

		snap, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.False(t, snap.AlreadyFrozen)
		assert.Equal(t, 1, snap.Accounts)

		partialLeft, err := cohortColl.CountDocuments(ctx, bson.D{
			{Key: "_id", Value: bson.D{{Key: "$nin", Value: bson.A{cohortMetaId, liveAccount}}}},
		})
		require.NoError(t, err)
		assert.Zero(t, partialLeft, "all 1,250 partial unfrozen rows must be deleted across <=1,000-row batches")

		// 2. Stalled CohortDrop Run A pauses after acquiring drop lock; clock advances 16m; Run B drops and creates a new snapshot.
		inDropA := make(chan struct{})
		releaseDropA := make(chan struct{})
		var dropCalls atomic.Int32
		sg.onCohortOp = func(op string) {
			if op == cohortOpDrop && dropCalls.Add(1) == 1 {
				close(inDropA)
				<-releaseDropA
			}
		}

		dropAErr := make(chan error, 1)
		go func() {
			dropAErr <- fx.CohortDrop(ctx)
		}()
		<-inDropA

		nowUnix.Add(16 * 60)
		require.NoError(t, fx.CohortDrop(ctx))
		newSnap, err := fx.CohortSnapshot(ctx)
		require.NoError(t, err)
		assert.False(t, newSnap.AlreadyFrozen)
		assert.Equal(t, 1, newSnap.Accounts)

		// Unblock stalled CohortDrop Run A: verifyAndRefreshDropLock rejects and leaves the newer snapshot intact!
		close(releaseDropA)
		require.ErrorIs(t, <-dropAErr, ErrCohortInProgress)
		sg.onCohortOp = nil

		survivingCount, err := cohortColl.CountDocuments(ctx, bson.D{{Key: "_id", Value: liveAccount}})
		require.NoError(t, err)
		assert.Equal(t, int64(1), survivingCount, "stalled CohortDrop must not drop newer snapshot")

		// 3. Stalled CohortDrop with expired lease also refuses even when no newer op replaced _meta yet.
		inDropC := make(chan struct{})
		releaseDropC := make(chan struct{})
		sg.onCohortOp = func(op string) {
			if op == cohortOpDrop {
				close(inDropC)
				<-releaseDropC
			}
		}
		dropCErr := make(chan error, 1)
		go func() {
			dropCErr <- fx.CohortDrop(ctx)
		}()
		<-inDropC
		nowUnix.Add(16 * 60)
		close(releaseDropC)
		require.ErrorIs(t, <-dropCErr, ErrCohortInProgress)
		sg.onCohortOp = nil

		survivingCount, err = cohortColl.CountDocuments(ctx, bson.D{{Key: "_id", Value: liveAccount}})
		require.NoError(t, err)
		assert.Equal(t, int64(1), survivingCount)
	})
}
