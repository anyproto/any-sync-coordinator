package fileusage

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-coordinator/accountlimit"
	"github.com/anyproto/any-sync-coordinator/accountlimit/mock_accountlimit"
	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
	"github.com/anyproto/any-sync-coordinator/spacestatus/mock_spacestatus"
)

var ctx = context.Background()

func row(spaceId, identity string, bytes, files uint64) *coordinatorproto.FileUsageRow {
	return &coordinatorproto.FileUsageRow{
		SpaceId:           spaceId,
		Identity:          identity,
		DurableBytes:      bytes,
		DurableFilesCount: files,
	}
}

func TestFileUsage_SharedSpaceChargesOwnerAndReturnsSpaceUsage(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.setSpace("space1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	fx.setSpace("space2", "alice", spacestatus.SpaceTypePersonal, spacestatus.SpaceStatusCreated)

	fx.nodeConf.EXPECT().FileV2NodeIds(gomock.Any()).Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice", FileStorageBytes: 1000}, nil).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "bob").
		Return(accountlimit.Limits{Identity: "bob", FileStorageBytes: 5000}, nil).AnyTimes()

	// Even if a broker reports a stale or participant identity on a non-1:1
	// space, coordinator spacestatus is authoritative: alice owns space1.
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("space1", "bob", 100, 2),
		row("space2", "alice", 50, 1),
	}))
	require.NoError(t, fx.Report(ctx, "node2", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 120, 3), // node2 is ahead, MAX wins
	}))

	// GetLimits resolves space1's owner ("alice") even if asked with "bob".
	resp, err := fx.GetLimits(ctx, "space1", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), resp.AccountLimitBytes)
	assert.Equal(t, uint64(170), resp.AccountTotalUsageBytes) // max(100,120) + 50
	assert.Equal(t, uint64(120), resp.SpaceUsageBytes)        // space1's slice alone
	assert.Equal(t, uint64(0), resp.SpaceLimitBytes)

	// Bob's personal pool stays untouched.
	bobResp, err := fx.GetLimits(ctx, "", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), bobResp.AccountTotalUsageBytes)

	// Absolute re-report replaces, never accumulates (GC shrink on node2).
	require.NoError(t, fx.Report(ctx, "node2", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 80, 2),
	}))
	resp, err = fx.GetLimits(ctx, "space1", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(150), resp.AccountTotalUsageBytes) // max(100,80) + 50
	assert.Equal(t, uint64(100), resp.SpaceUsageBytes)
}

func TestFileUsage_OneToOneChargesEachMemberSeparately(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	// In spacestatus, a 1:1 space's Identity field is whichever writer signed first,
	// but Type == SpaceTypeOneToOne keeps billing per-member.
	fx.setSpace("dm1", "alice", spacestatus.SpaceTypeOneToOne, spacestatus.SpaceStatusCreated)

	fx.nodeConf.EXPECT().FileV2NodeIds("dm1").Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice", FileStorageBytes: 1000}, nil).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "bob").
		Return(accountlimit.Limits{Identity: "bob", FileStorageBytes: 2000}, nil).AnyTimes()

	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("dm1", "alice", 300, 1),
		row("dm1", "bob", 700, 2),
		row("dm1", "", 99, 1), // unattributed 1:1 row is ignored
	}))

	aliceResp, err := fx.GetLimits(ctx, "dm1", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), aliceResp.AccountLimitBytes)
	assert.Equal(t, uint64(300), aliceResp.AccountTotalUsageBytes)
	assert.Equal(t, uint64(300), aliceResp.SpaceUsageBytes)

	bobResp, err := fx.GetLimits(ctx, "dm1", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(2000), bobResp.AccountLimitBytes)
	assert.Equal(t, uint64(700), bobResp.AccountTotalUsageBytes)
	assert.Equal(t, uint64(700), bobResp.SpaceUsageBytes)
}

func TestFileUsage_RollingUpgradeMigratesLegacyPerUploaderDocs(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.setSpace("space1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	fx.nodeConf.EXPECT().FileV2NodeIds("space1").Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice", FileStorageBytes: 1000}, nil).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "bob").
		Return(accountlimit.Limits{Identity: "bob", FileStorageBytes: 1000}, nil).AnyTimes()

	// Seed pre-upgrade per-uploader documents directly in Mongo.
	coll := fx.db.Db().Collection(collName)
	now := time.Now()
	_, err := coll.InsertMany(ctx, []any{
		usageDoc{Id: "space1/alice", SpaceId: "space1", Identity: "alice", PerNode: []nodeReport{{NodeId: "node1", Bytes: 100, Files: 1, UpdatedAt: now}}},
		usageDoc{Id: "space1/bob", SpaceId: "space1", Identity: "bob", PerNode: []nodeReport{{NodeId: "node1", Bytes: 250, Files: 2, UpdatedAt: now}}},
	})
	require.NoError(t, err)

	// An un-upgraded filenode2 sends separate per-uploader rows (plus a duplicate
	// row for alice to verify identical (spaceId, identity) pairs don't double-sum).
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 999, 9), // superseded duplicate in same batch
		row("space1", "alice", 100, 1),
		row("space1", "bob", 250, 2),
	}))

	// Legacy space1/* docs are cleaned up and replaced by the single space1 doc.
	cnt, err := coll.CountDocuments(ctx, bson.M{"spaceId": "space1"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), cnt)

	aliceResp, err := fx.GetLimits(ctx, "space1", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(350), aliceResp.AccountTotalUsageBytes)
	assert.Equal(t, uint64(350), aliceResp.SpaceUsageBytes)

	bobResp, err := fx.GetLimits(ctx, "", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), bobResp.AccountTotalUsageBytes)
}

func TestFileUsage_OwnerChangeHookMovesQuotaImmediately(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.setSpace("space1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	fx.nodeConf.EXPECT().FileV2NodeIds("space1").Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice", FileStorageBytes: 1000}, nil).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "bob").
		Return(accountlimit.Limits{Identity: "bob", FileStorageBytes: 2000}, nil).AnyTimes()

	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 450, 3),
	}))
	require.NotNil(t, fx.ownerHook)

	// Ownership transfers from alice to bob while brokers are idle/offloaded.
	fx.setSpace("space1", "bob", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	require.NoError(t, fx.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return fx.ownerHook(txCtx, "space1", "bob")
	}))

	aliceResp, err := fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), aliceResp.AccountTotalUsageBytes)

	bobResp, err := fx.GetLimits(ctx, "space1", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(450), bobResp.AccountTotalUsageBytes)
	assert.Equal(t, uint64(450), bobResp.SpaceUsageBytes)

	// A stale offloaded broker sweep still carrying "alice" does NOT revert the owner.
	require.NoError(t, fx.Report(ctx, "node2", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 450, 3),
	}))
	aliceResp, err = fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), aliceResp.AccountTotalUsageBytes)
}

func TestFileUsage_NonMemberAndDeletedSpacesDropped(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.setSpace("space1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	fx.setSpace("deleted1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusDeleted)

	fx.nodeConf.EXPECT().FileV2NodeIds(gomock.Any()).Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice"}, nil).AnyTimes()

	require.NoError(t, fx.Report(ctx, "stranger", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 999, 9),
	}))
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("deleted1", "alice", 500, 2),
	}))

	resp, err := fx.GetLimits(ctx, "space1", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), resp.AccountTotalUsageBytes)
}

func TestFileUsage_SpaceRemoveHook(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.setSpace("space1", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	fx.setSpace("space2", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)

	fx.nodeConf.EXPECT().FileV2NodeIds(gomock.Any()).Return([]string{"node1", "node2"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), "alice").
		Return(accountlimit.Limits{Identity: "alice"}, nil).AnyTimes()

	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		row("space1", "alice", 100, 2),
		row("space2", "alice", 50, 1),
	}))
	require.NotNil(t, fx.removeHook)
	require.NoError(t, fx.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		return fx.removeHook(txCtx, "space1")
	}))

	resp, err := fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(50), resp.AccountTotalUsageBytes)
}

func TestEffectiveBytes(t *testing.T) {
	now := time.Now()
	members := []string{"node1", "node2"}
	fresh := func(nodeId string, bytes int64) nodeReport {
		return nodeReport{NodeId: nodeId, Bytes: bytes, UpdatedAt: now.Add(-time.Minute)}
	}
	stale := func(nodeId string, bytes int64, age time.Duration) nodeReport {
		return nodeReport{NodeId: nodeId, Bytes: bytes, UpdatedAt: now.Add(-age)}
	}

	t.Run("max over fresh members", func(t *testing.T) {
		doc := usageDoc{PerNode: []nodeReport{fresh("node1", 100), fresh("node2", 120)}}
		assert.Equal(t, uint64(120), effectiveBytes(doc, members, now))
	})
	t.Run("expired member loses to fresh member", func(t *testing.T) {
		doc := usageDoc{PerNode: []nodeReport{stale("node1", 500, 2*time.Hour), fresh("node2", 120)}}
		assert.Equal(t, uint64(120), effectiveBytes(doc, members, now))
	})
	t.Run("all expired retains newest", func(t *testing.T) {
		doc := usageDoc{PerNode: []nodeReport{stale("node1", 500, 3*time.Hour), stale("node2", 300, 2*time.Hour)}}
		assert.Equal(t, uint64(300), effectiveBytes(doc, members, now))
	})
	t.Run("resharded away retains newest non-member", func(t *testing.T) {
		doc := usageDoc{PerNode: []nodeReport{fresh("oldNode", 400)}}
		assert.Equal(t, uint64(400), effectiveBytes(doc, []string{"newNode1", "newNode2"}, now))
	})
	t.Run("member report beats fresher non-member", func(t *testing.T) {
		doc := usageDoc{PerNode: []nodeReport{stale("node1", 100, time.Minute), fresh("oldNode", 900)}}
		assert.Equal(t, uint64(100), effectiveBytes(doc, members, now))
	})
	t.Run("empty doc is zero", func(t *testing.T) {
		assert.Equal(t, uint64(0), effectiveBytes(usageDoc{}, members, now))
	})
}

func newFixture(t *testing.T) *fixture {
	ctrl := gomock.NewController(t)
	fx := &fixture{
		FileUsage:    New(),
		nodeConf:     mock_nodeconf.NewMockService(ctrl),
		accountLimit: mock_accountlimit.NewMockAccountLimit(ctrl),
		spaceStatus:  mock_spacestatus.NewMockSpaceStatus(ctrl),
		spaces:       make(map[string]spacestatus.StatusEntry),
		a:            new(app.App),
		ctrl:         ctrl,
	}

	fx.nodeConf.EXPECT().Init(gomock.Any()).AnyTimes()
	fx.nodeConf.EXPECT().Name().Return(nodeconf.CName).AnyTimes()
	fx.nodeConf.EXPECT().Run(gomock.Any()).AnyTimes()
	fx.nodeConf.EXPECT().Close(gomock.Any()).AnyTimes()

	fx.accountLimit.EXPECT().Init(gomock.Any()).AnyTimes()
	fx.accountLimit.EXPECT().Name().Return(accountlimit.CName).AnyTimes()

	fx.spaceStatus.EXPECT().Init(gomock.Any()).AnyTimes()
	fx.spaceStatus.EXPECT().Name().Return(spacestatus.CName).AnyTimes()
	fx.spaceStatus.EXPECT().Run(gomock.Any()).AnyTimes()
	fx.spaceStatus.EXPECT().Close(gomock.Any()).AnyTimes()
	fx.spaceStatus.EXPECT().RegisterSpaceRemoveHook(gomock.Any()).
		Do(func(fn func(mongo.SessionContext, string) error) {
			fx.removeHook = fn
		})
	fx.spaceStatus.EXPECT().RegisterOwnerChangeHook(gomock.Any()).
		Do(func(fn func(mongo.SessionContext, string, string) error) {
			fx.ownerHook = fn
		})
	fx.spaceStatus.EXPECT().Status(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, spaceId string) (spacestatus.StatusEntry, error) {
			st, ok := fx.spaces[spaceId]
			if !ok {
				return spacestatus.StatusEntry{}, coordinatorproto.ErrSpaceNotExists
			}
			return st, nil
		}).AnyTimes()
	fx.spaceStatus.EXPECT().StatusMany(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, ids []string) (map[string]spacestatus.StatusEntry, error) {
			out := make(map[string]spacestatus.StatusEntry, len(ids))
			for _, id := range ids {
				if st, ok := fx.spaces[id]; ok {
					out[id] = st
				}
			}
			if fn := fx.afterStatusMany; fn != nil {
				fx.afterStatusMany = nil
				fn()
			}
			return out, nil
		}).AnyTimes()

	fx.a.Register(db.New()).
		Register(fx.FileUsage).
		Register(fx.nodeConf).
		Register(fx.accountLimit).
		Register(fx.spaceStatus).
		Register(&testConfig{})

	require.NoError(t, fx.a.Start(ctx))
	fx.db = fx.a.MustComponent(db.CName).(db.Database)
	_ = fx.db.Db().Collection(collName).Drop(ctx)
	return fx
}

type fixture struct {
	FileUsage
	a            *app.App
	ctrl         *gomock.Controller
	db           db.Database
	nodeConf     *mock_nodeconf.MockService
	accountLimit *mock_accountlimit.MockAccountLimit
	spaceStatus  *mock_spacestatus.MockSpaceStatus
	spaces       map[string]spacestatus.StatusEntry
	removeHook      func(txCtx mongo.SessionContext, spaceId string) error
	ownerHook       func(txCtx mongo.SessionContext, spaceId, newOwnerId string) error
	afterStatusMany func()
}

func (fx *fixture) setSpace(spaceId, owner string, spType spacestatus.SpaceType, status int) {
	fx.spaces[spaceId] = spacestatus.StatusEntry{
		SpaceId:  spaceId,
		Identity: owner,
		Type:     spType,
		Status:   status,
	}
}

func (fx *fixture) finish(t *testing.T) {
	require.NoError(t, fx.a.Close(ctx))
}

func TestFileUsage_ConcurrentDeleteAndOwnerChangeReconciliation(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish(t)

	fx.nodeConf.EXPECT().FileV2NodeIds(gomock.Any()).Return([]string{"node1"}).AnyTimes()
	fx.accountLimit.EXPECT().GetLimits(gomock.Any(), gomock.Any()).
		Return(accountlimit.Limits{FileStorageBytes: 10000}, nil).AnyTimes()

	// 1. Unregistered space falls back to per-member slice, then self-heals once registered as non-1:1.
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "unreg.sp", Identity: "bob", DurableBytes: 300, DurableFilesCount: 1},
	}))
	unregLim, err := fx.GetLimits(ctx, "unreg.sp", "bob")
	require.NoError(t, err)
	assert.Equal(t, uint64(300), unregLim.AccountTotalUsageBytes)
	assert.Equal(t, uint64(300), unregLim.SpaceUsageBytes)

	// Once registered as a shared space owned by alice, the next report moves usage to alice and cleans bob's legacy row.
	fx.setSpace("unreg.sp", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "unreg.sp", Identity: "alice", DurableBytes: 300, DurableFilesCount: 1},
	}))
	bobAfterHeal, err := fx.GetLimits(ctx, "", "bob")
	require.NoError(t, err)
	assert.Zero(t, bobAfterHeal.AccountTotalUsageBytes, "legacy unregistered per-member row must be cleaned")
	aliceAfterHeal, err := fx.GetLimits(ctx, "unreg.sp", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(300), aliceAfterHeal.AccountTotalUsageBytes)

	// 2. SpaceStatusDeletionPending is still counted until SpaceStatusDeleted.
	fx.setSpace("pending.sp", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusDeletionPending)
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "pending.sp", Identity: "alice", DurableBytes: 400, DurableFilesCount: 2},
	}))
	alicePending, err := fx.GetLimits(ctx, "pending.sp", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(700), alicePending.AccountTotalUsageBytes)
	assert.Equal(t, uint64(400), alicePending.SpaceUsageBytes)

	// 3. Race: space transitions to SpaceStatusDeleted AFTER initial StatusMany read and BEFORE BulkWrite.
	fx.afterStatusMany = func() {
		fx.setSpace("pending.sp", "alice", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusDeleted)
		_ = fx.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			return fx.removeHook(txCtx, "pending.sp")
		})
	}
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "pending.sp", Identity: "alice", DurableBytes: 400, DurableFilesCount: 2},
	}))
	aliceAfterDelRace, err := fx.GetLimits(ctx, "pending.sp", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(300), aliceAfterDelRace.AccountTotalUsageBytes, "post-write reconciliation must purge concurrently deleted space")
	assert.Zero(t, aliceAfterDelRace.SpaceUsageBytes)

	// 4. Race: ChangeOwner commits AFTER initial StatusMany read and BEFORE BulkWrite.
	fx.afterStatusMany = func() {
		fx.setSpace("unreg.sp", "carol", spacestatus.SpaceTypeRegular, spacestatus.SpaceStatusCreated)
		_ = fx.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
			return fx.ownerHook(txCtx, "unreg.sp", "carol")
		})
	}
	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "unreg.sp", Identity: "alice", DurableBytes: 500, DurableFilesCount: 2},
	}))
	aliceAfterOwnerRace, err := fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Zero(t, aliceAfterOwnerRace.AccountTotalUsageBytes, "old owner must not be re-charged by racing Report")
	carolAfterOwnerRace, err := fx.GetLimits(ctx, "unreg.sp", "carol")
	require.NoError(t, err)
	assert.Equal(t, uint64(500), carolAfterOwnerRace.AccountTotalUsageBytes, "new owner receives racing Report usage")
	assert.Equal(t, uint64(500), carolAfterOwnerRace.SpaceUsageBytes)

	// 5. Self-repair: if a stray doc survived in fileUsage for a SpaceStatusDeleted space
	// (e.g. a previous post-write reconcile failed), a subsequent Report purges it in step 2.
	_, err = fx.FileUsage.(*fileUsage).coll.InsertOne(ctx, usageDoc{
		Id:       "pending.sp",
		SpaceId:  "pending.sp",
		Identity: "alice",
		PerNode: []nodeReport{{
			NodeId:    "node1",
			Bytes:     400,
			Files:     2,
			UpdatedAt: time.Now(),
		}},
	})
	require.NoError(t, err)
	aliceWithStray, err := fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Equal(t, uint64(400), aliceWithStray.AccountTotalUsageBytes)

	require.NoError(t, fx.Report(ctx, "node1", []*coordinatorproto.FileUsageRow{
		{SpaceId: "pending.sp", Identity: "alice", DurableBytes: 400, DurableFilesCount: 2},
	}))
	aliceAfterRepair, err := fx.GetLimits(ctx, "", "alice")
	require.NoError(t, err)
	assert.Zero(t, aliceAfterRepair.AccountTotalUsageBytes, "step-2 DeleteMany must purge stray docs for SpaceStatusDeleted spaces")
}

type testConfig struct{}

func (c *testConfig) Init(_ *app.App) error { return nil }
func (c *testConfig) Name() string          { return "config" }

func (c *testConfig) GetMongo() db.Mongo {
	return db.Mongo{
		Connect:  "mongodb://localhost:27017",
		Database: "coordinator_unittest",
	}
}
