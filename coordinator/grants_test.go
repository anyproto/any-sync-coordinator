package coordinator

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/acl"
	"github.com/anyproto/any-sync/acl/mock_acl"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/pool/mock_pool"
	"github.com/anyproto/any-sync/net/rpc/limiter/limiterproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-coordinator/accountlimit"
	"github.com/anyproto/any-sync-coordinator/accountlimit/mock_accountlimit"
	"github.com/anyproto/any-sync-coordinator/acleventlog"
	"github.com/anyproto/any-sync-coordinator/acleventlog/mock_acleventlog"
	"github.com/anyproto/any-sync-coordinator/config"
	"github.com/anyproto/any-sync-coordinator/coordinatorlog"
	"github.com/anyproto/any-sync-coordinator/coordinatorlog/mock_coordinatorlog"
	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/deletionlog"
	"github.com/anyproto/any-sync-coordinator/deletionlog/mock_deletionlog"
	"github.com/anyproto/any-sync-coordinator/fileusage"
	"github.com/anyproto/any-sync-coordinator/fileusage/mock_fileusage"
	"github.com/anyproto/any-sync-coordinator/inbox"
	"github.com/anyproto/any-sync-coordinator/inbox/mock_inbox"
	"github.com/anyproto/any-sync-coordinator/invitestore"
	"github.com/anyproto/any-sync-coordinator/invitestore/mock_invitestore"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
	"github.com/anyproto/any-sync-coordinator/spacestatus/mock_spacestatus"
	"github.com/anyproto/any-sync-coordinator/subscribe"
	"github.com/anyproto/any-sync-coordinator/subscribe/mock_subscribe"
	"github.com/anyproto/any-sync-coordinator/syncgrants"
)

type recordedRequestLog struct {
	rpc    string
	fields []zap.Field
}

type recordingMetric struct {
	metric.Metric
	logs []recordedRequestLog
	mu   sync.Mutex
}

func (m *recordingMetric) RequestLog(ctx context.Context, rpc string, fields ...zap.Field) {
	m.mu.Lock()
	m.logs = append(m.logs, recordedRequestLog{
		rpc:    rpc,
		fields: slices.Clone(fields),
	})
	m.mu.Unlock()
	m.Metric.RequestLog(ctx, rpc, fields...)
}

func (m *recordingMetric) snapshot() []recordedRequestLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.logs)
}

type grantsFixture struct {
	*coordinator
	a           *app.App
	ctrl        *gomock.Controller
	db          db.Database
	metric      *recordingMetric
	syncGrants  syncgrants.SyncGrants
	nodeConf    *mock_nodeconf.MockService
	spaceStatus *mock_spacestatus.MockSpaceStatus
	coordLog    *mock_coordinatorlog.MockCoordinatorLog
	aclEventLog *mock_acleventlog.MockAclEventLog
	acl         *mock_acl.MockAclService
	pool        *mock_pool.MockService
	inviteStore *mock_invitestore.MockInviteStore
}

func newGrantsFixture(t *testing.T, grantsCfg syncgrants.Config) *grantsFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	dbName := fmt.Sprintf("coordinator_unittest_rpcgrants_%d", time.Now().UnixNano())
	cfg := &config.Config{
		Mongo: db.Mongo{
			Connect:  "mongodb://localhost:27017",
			Database: dbName,
		},
		SyncGrants: grantsCfg,
	}

	database := db.New()
	m := &recordingMetric{Metric: metric.New()}
	sg := syncgrants.New()

	fx := &grantsFixture{
		coordinator: New().(*coordinator),
		a:           new(app.App),
		ctrl:        ctrl,
		db:          database,
		metric:      m,
		syncGrants:  sg,
		nodeConf:    mock_nodeconf.NewMockService(ctrl),
		spaceStatus: mock_spacestatus.NewMockSpaceStatus(ctrl),
		coordLog:    mock_coordinatorlog.NewMockCoordinatorLog(ctrl),
		aclEventLog: mock_acleventlog.NewMockAclEventLog(ctrl),
		acl:         mock_acl.NewMockAclService(ctrl),
		pool:        mock_pool.NewMockService(ctrl),
		inviteStore: mock_invitestore.NewMockInviteStore(ctrl),
	}

	deletionLog := mock_deletionlog.NewMockDeletionLog(ctrl)
	inboxSvc := mock_inbox.NewMockInboxService(ctrl)
	subscribeSvc := mock_subscribe.NewMockSubscribeService(ctrl)
	accountLimit := mock_accountlimit.NewMockAccountLimit(ctrl)
	fileUsage := mock_fileusage.NewMockFileUsage(ctrl)

	anymock.ExpectComp(fx.nodeConf.EXPECT(), nodeconf.CName)
	anymock.ExpectComp(fx.spaceStatus.EXPECT(), spacestatus.CName)
	anymock.ExpectComp(fx.coordLog.EXPECT(), coordinatorlog.CName)
	anymock.ExpectComp(deletionLog.EXPECT(), deletionlog.CName)
	anymock.ExpectComp(inboxSvc.EXPECT(), inbox.CName)
	anymock.ExpectComp(subscribeSvc.EXPECT(), subscribe.CName)
	anymock.ExpectComp(fx.acl.EXPECT(), acl.CName)
	anymock.ExpectComp(accountLimit.EXPECT(), accountlimit.CName)
	anymock.ExpectComp(fileUsage.EXPECT(), fileusage.CName)
	anymock.ExpectComp(fx.aclEventLog.EXPECT(), acleventlog.CName)
	anymock.ExpectComp(fx.pool.EXPECT(), pool.CName)
	anymock.ExpectComp(fx.inviteStore.EXPECT(), invitestore.CName)

	fx.a.Register(cfg).
		Register(database).
		Register(m).
		Register(&accounttest.AccountTestService{}).
		Register(fx.nodeConf).
		Register(fx.spaceStatus).
		Register(fx.coordLog).
		Register(fx.aclEventLog).
		Register(deletionLog).
		Register(inboxSvc).
		Register(subscribeSvc).
		Register(fx.acl).
		Register(accountLimit).
		Register(fileUsage).
		Register(fx.pool).
		Register(fx.inviteStore).
		Register(sg).
		Register(rpctest.NewTestServer()).
		Register(fx.coordinator)

	require.NoError(t, fx.a.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, fx.a.Close(context.Background()))
		require.NoError(t, database.Db().Drop(context.Background()))
		ctrl.Finish()
	})
	return fx
}

func TestRpcHandler_AccountGrantsSet(t *testing.T) {
	fx := newGrantsFixture(t, syncgrants.Config{Mode: syncgrants.ModeGrants})

	alice := newAccount(t).SignKey.GetPublic().Account()
	bob := newAccount(t).SignKey.GetPublic().Account()

	const ppPeer = "pp.peer"
	const treePeer = "tree.peer"
	ppCtx := peer.CtxWithPeerId(context.Background(), ppPeer)
	treeCtx := peer.CtxWithPeerId(context.Background(), treePeer)

	fx.nodeConf.EXPECT().NodeTypes(ppPeer).Return([]nodeconf.NodeType{nodeconf.NodeTypePaymentProcessingNode}).AnyTimes()
	fx.nodeConf.EXPECT().NodeTypes(treePeer).Return([]nodeconf.NodeType{nodeconf.NodeTypeTree}).AnyTimes()

	t.Run("rejects non-provider peers", func(t *testing.T) {
		_, err := fx.drpcHandler.AccountGrantsSet(treeCtx, &coordinatorproto.AccountGrantsSetRequest{})
		require.ErrorIs(t, err, coordinatorproto.ErrForbidden)
	})

	t.Run("rejects reserved sources before applying any entry", func(t *testing.T) {
		_, err := fx.drpcHandler.AccountGrantsSet(ppCtx, &coordinatorproto.AccountGrantsSetRequest{
			Entries: []*coordinatorproto.AccountGrantsEntry{
				{
					Identity: alice,
					Source:   syncgrants.SourcePP,
					Revision: 1,
					Grants: []*authproto.Grant{{
						Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
						ValidUntil: 2000,
						Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
					}},
				},
				{
					Identity: bob,
					Source:   syncgrants.SourceAdmin,
					Revision: 1,
				},
			},
		})
		require.ErrorIs(t, err, coordinatorproto.ErrForbidden)

		rows, getErr := fx.syncGrants.Get(context.Background(), alice)
		require.NoError(t, getErr)
		assert.Empty(t, rows)
	})

	t.Run("applies valid entries and reports positional invalid entries", func(t *testing.T) {
		resp, err := fx.drpcHandler.AccountGrantsSet(ppCtx, &coordinatorproto.AccountGrantsSetRequest{
			Entries: []*coordinatorproto.AccountGrantsEntry{
				{
					Identity: alice,
					Source:   syncgrants.SourcePP,
					Revision: 100,
					Grants: []*authproto.Grant{{
						Perms:      []authproto.Permission{authproto.Permission_SyncWrite, authproto.Permission_FileWrite},
						ValidUntil: 1800000000,
						Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
					}},
				},
				{
					Identity: "not-an-identity",
					Source:   syncgrants.SourcePP,
					Revision: 1,
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, resp.Results, 2)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, resp.Results[0].Status)
		assert.Equal(t, uint64(100), resp.Results[0].StoredRevision)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, resp.Results[1].Status)
		assert.Zero(t, resp.Results[1].StoredRevision)
	})
}

func TestRpcHandler_GetSyncReceipt(t *testing.T) {
	t.Run("open mode signs valid receipt with zero coordLog writes", func(t *testing.T) {
		fx := newGrantsFixture(t, syncgrants.Config{
			Mode:     syncgrants.ModeOpen,
			Enforced: false,
		})
		caller := newAccount(t)
		callerCtx := accountCtx(t, caller.SignKey.GetPublic())

		// Missing identity fails cleanly.
		_, err := fx.drpcHandler.GetSyncReceipt(context.Background(), &coordinatorproto.GetSyncReceiptRequest{})
		require.Error(t, err)

		// fx.coordLog and fx.aclEventLog have zero expectations: any log write would fail gomock.
		resp, err := fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.NoError(t, err)
		assert.False(t, resp.Enforced)
		assert.Zero(t, resp.RetryAfter)

		networkId := fx.account.SignKey.GetPublic().Network()
		payload, err := auth.VerifyReceipt(networkId, resp.Receipt)
		require.NoError(t, err)
		require.Len(t, payload.Grants, 1)
		assert.True(t, payload.Grants[0].GetAllSpaces())
		assert.Empty(t, fx.metric.snapshot())
	})

	t.Run("grants mode invalidates cached receipt on AccountGrantsSet and enforces rate limit", func(t *testing.T) {
		fx := newGrantsFixture(t, syncgrants.Config{
			Mode:         syncgrants.ModeGrants,
			Enforced:     true,
			ReceiptRate:  0.01,
			ReceiptBurst: 4,
		})
		const ppPeer = "pp.peer"
		ppCtx := peer.CtxWithPeerId(context.Background(), ppPeer)
		fx.nodeConf.EXPECT().NodeTypes(ppPeer).Return([]nodeconf.NodeType{nodeconf.NodeTypePaymentProcessingNode}).AnyTimes()

		caller := newAccount(t)
		callerPub := caller.SignKey.GetPublic()
		callerCtx := accountCtx(t, callerPub)
		networkId := fx.account.SignKey.GetPublic().Network()

		// 1. Empty receipt initially.
		r1, err := fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.NoError(t, err)
		assert.True(t, r1.Enforced)
		assert.Equal(t, uint32(21600), r1.RetryAfter)
		p1, err := auth.VerifyReceipt(networkId, r1.Receipt)
		require.NoError(t, err)
		assert.Empty(t, p1.Grants)

		// 2. Cached hit before AccountGrantsSet.
		r2, err := fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.NoError(t, err)
		assert.Equal(t, r1.Receipt, r2.Receipt)

		// 3. AccountGrantsSet over RPC immediately invalidates cached receipt.
		exp := uint64(time.Now().Add(2 * time.Hour).Unix())
		setResp, err := fx.drpcHandler.AccountGrantsSet(ppCtx, &coordinatorproto.AccountGrantsSetRequest{
			Entries: []*coordinatorproto.AccountGrantsEntry{{
				Identity: callerPub.Account(),
				Source:   syncgrants.SourcePP,
				Revision: 1,
				Grants: []*authproto.Grant{{
					Perms:      []authproto.Permission{authproto.Permission_SyncWrite, authproto.Permission_FileWrite},
					ValidUntil: exp,
					Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
				}},
			}},
		})
		require.NoError(t, err)
		require.Len(t, setResp.Results, 1)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, setResp.Results[0].Status)

		// 4. Next GetSyncReceipt immediately returns the newly granted receipt (not the cached empty one).
		r3, err := fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.NoError(t, err)
		assert.Zero(t, r3.RetryAfter)
		p3, err := auth.VerifyReceipt(networkId, r3.Receipt)
		require.NoError(t, err)
		require.Len(t, p3.Grants, 1)
		assert.Equal(t, exp, p3.Grants[0].ValidUntil)

		// 5. Consume 4th burst token, then 5th request hits ErrLimitExceeded.
		_, err = fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.NoError(t, err)
		_, err = fx.drpcHandler.GetSyncReceipt(callerCtx, &coordinatorproto.GetSyncReceiptRequest{})
		require.ErrorIs(t, err, limiterproto.ErrLimitExceeded)
	})
}
