package syncgrants

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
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
	spaceStatus spacestatus.Config
	testAppConfig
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
	_, err = fx.CohortGrant(ctx, 1800000000)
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
	applied, err := fx.CohortApply(ctx, date1)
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

	applied, err = fx.CohortApply(ctx, date1)
	require.NoError(t, err)
	assert.Equal(t, 4, applied)
	sameRows, err := fx.Get(ctx, createdTech)
	require.NoError(t, err)
	assert.Equal(t, rev1, sameRows[0].Revision)

	// Rerun with updated date2 advances revision monotonically and updates validUntil.
	date2 := date1 + 7*24*3600
	applied, err = fx.CohortApply(ctx, date2)
	require.NoError(t, err)
	assert.Equal(t, 4, applied)
	updatedRows, err := fx.Get(ctx, createdTech)
	require.NoError(t, err)
	assert.Greater(t, updatedRows[0].Revision, rev1)
	assert.Equal(t, date2, updatedRows[0].Grants[0].ValidUntil)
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

	spacesColl := database.Db().Collection(spacestatus.DefaultSpacesCollName)
	_, err := spacesColl.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "tech.alice"}, {Key: "identity", Value: alice}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "tech.bob.1"}, {Key: "identity", Value: bob}, {Key: "type", Value: spacestatus.SpaceTypeTech}, {Key: "status", Value: spacestatus.SpaceStatusCreated}},
		bson.D{{Key: "_id", Value: "tech.bob.2"}, {Key: "identity", Value: bob}, {Key: "status", Value: spacestatus.SpaceStatusDeletionPending}},
	})
	require.NoError(t, err)

	exp := uint64(time.Now().Add(24 * time.Hour).Unix())
	applied, err := sg.CohortApply(ctx, exp)
	require.NoError(t, err)
	assert.Equal(t, 2, applied)

	// Warm alice's receipt cache before deletion.
	rBefore, err := sg.IssueReceipt(ctx, netKey, alicePub)
	require.NoError(t, err)
	pBefore, err := auth.VerifyReceipt(netPub.Network(), rBefore.Receipt)
	require.NoError(t, err)
	require.Len(t, pBefore.Grants, 1)

	// Final deletion of alice's tech space passes ONLY spaceId ("tech.alice") inside db.Tx.
	require.NoError(t, database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return removeHook(txCtx, "tech.alice")
	}))

	// Alice is removed from cohort, her transition grant is tombstoned, and her cached receipt is invalidated.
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
	require.NoError(t, database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return removeHook(txCtx, "tech.bob.1")
	}))
	require.NoError(t, sg.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable))

	require.NoError(t, database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return removeHook(txCtx, "tech.bob.2")
	}))
	require.ErrorIs(t, sg.CheckWrite(ctx, bob, "any.space", OpSpaceMakeShareable), auth.ErrGrantRequired)

	// Now 0 accounts remain in the cohort, yet sentinel _meta keeps it frozen so a rerun NEVER rescans spaces!
	late := newAccountIdentity(t)
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "tech.late"},
		{Key: "identity", Value: late},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	applied, err = sg.CohortApply(ctx, exp+3600)
	require.NoError(t, err)
	assert.Zero(t, applied)
	lateRows, err := sg.Get(ctx, late)
	require.NoError(t, err)
	assert.Empty(t, lateRows)

	// CohortDrop drops the collection and sentinel cleanly, and subsequent space-remove tx hooks remain no-ops.
	require.NoError(t, sg.CohortDrop(ctx))
	_, err = sg.CohortGrant(ctx, exp+3600)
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
	applied, err := sg.CohortApply(ctx, exp)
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
