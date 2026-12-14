package coordinator

import (
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-coordinator/accountlimit"
	"github.com/anyproto/any-sync-coordinator/acleventlog"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

func TestRpcHandler_SpaceStatusCheckMany(t *testing.T) {
	_, pubKey, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	pubKeyData, err := pubKey.Marshall()
	require.NoError(t, err)
	ctx = peer.CtxWithIdentity(ctx, pubKeyData)

	t.Run("success", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)

		aLimits := accountlimit.Limits{
			SpaceMembersRead:  4,
			SpaceMembersWrite: 3,
			SharedSpacesLimit: 2,
			ChildSpacesLimit:  5,
		}

		fx.accountLimit.EXPECT().GetLimits(ctx, pubKey.Account()).Return(aLimits, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "space1").Return(spacestatus.StatusEntry{
			SpaceId:  "space1",
			Identity: pubKey.Account(),
		}, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "space2").Return(spacestatus.StatusEntry{
			SpaceId:  "space2",
			Identity: "other account",
		}, nil)

		resp, err := fx.drpcHandler.SpaceStatusCheckMany(ctx, &coordinatorproto.SpaceStatusCheckManyRequest{
			SpaceIds: []string{"space1", "space2"},
		})
		require.NoError(t, err)

		require.Len(t, resp.Payloads, 2)
		require.NotNil(t, resp.AccountLimits)

		assert.Equal(t, aLimits.SharedSpacesLimit, resp.AccountLimits.SharedSpacesLimit)
		assert.Equal(t, aLimits.ChildSpacesLimit, resp.AccountLimits.ChildSpacesLimit)
		assert.Equal(t, resp.Payloads[0].GetLimits().ReadMembers, aLimits.SpaceMembersRead)
		assert.Equal(t, resp.Payloads[0].GetLimits().WriteMembers, aLimits.SpaceMembersWrite)
		assert.Nil(t, resp.Payloads[1].GetLimits())
	})
	t.Run("a space the coordinator does not know answers NotExists in its place, and no error", func(t *testing.T) {
		const own, shared, unknown = "own", "shared", "unknown"
		aLimits := accountlimit.Limits{SpaceMembersRead: 4, SpaceMembersWrite: 3, SharedSpacesLimit: 2, ChildSpacesLimit: 5}
		// payload is what tells the payloads of the three spaces apart
		type payload struct {
			status   coordinatorproto.SpaceStatus
			isShared bool
			isOwner  bool
		}
		expected := map[string]payload{
			own:     {status: coordinatorproto.SpaceStatus_SpaceStatusCreated, isOwner: true},
			shared:  {status: coordinatorproto.SpaceStatus_SpaceStatusCreated, isShared: true},
			unknown: {status: coordinatorproto.SpaceStatus_SpaceStatusNotExists},
		}
		for name, spaceIds := range map[string][]string{
			"the last of the request":           {own, shared, unknown},
			"the only one":                      {unknown},
			"between two the coordinator knows": {own, unknown, shared},
		} {
			t.Run(name, func(t *testing.T) {
				fx := newFixture(t)
				defer fx.finish(t)
				fx.accountLimit.EXPECT().GetLimits(ctx, pubKey.Account()).Return(aLimits, nil)
				fx.spaceStatus.EXPECT().Status(ctx, own).Return(spacestatus.StatusEntry{SpaceId: own, Identity: pubKey.Account()}, nil).AnyTimes()
				fx.spaceStatus.EXPECT().Status(ctx, shared).Return(spacestatus.StatusEntry{SpaceId: shared, Identity: "other account", IsShareable: true}, nil).AnyTimes()
				fx.spaceStatus.EXPECT().Status(ctx, unknown).Return(spacestatus.StatusEntry{}, coordinatorproto.ErrSpaceNotExists).AnyTimes()

				resp, err := fx.drpcHandler.SpaceStatusCheckMany(ctx, &coordinatorproto.SpaceStatusCheckManyRequest{SpaceIds: spaceIds})
				require.NoError(t, err)
				require.NotNil(t, resp)

				var want, got []payload
				for _, spaceId := range spaceIds {
					want = append(want, expected[spaceId])
				}
				for _, p := range resp.Payloads {
					got = append(got, payload{
						status:   p.Status,
						isShared: p.IsShared,
						isOwner:  p.Permissions == coordinatorproto.SpacePermissions_SpacePermissionsOwner,
					})
				}
				assert.Equal(t, want, got)
				require.NotNil(t, resp.AccountLimits)
				assert.Equal(t, aLimits.SharedSpacesLimit, resp.AccountLimits.SharedSpacesLimit)
				assert.Equal(t, aLimits.ChildSpacesLimit, resp.AccountLimits.ChildSpacesLimit)
			})
		}
	})
	t.Run("unknown last id", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)

		fx.accountLimit.EXPECT().GetLimits(ctx, pubKey.Account()).Return(accountlimit.Limits{}, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "space1").Return(spacestatus.StatusEntry{
			SpaceId:  "space1",
			Identity: pubKey.Account(),
		}, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "unknown").Return(spacestatus.StatusEntry{}, coordinatorproto.ErrSpaceNotExists)

		resp, err := fx.drpcHandler.SpaceStatusCheckMany(ctx, &coordinatorproto.SpaceStatusCheckManyRequest{
			SpaceIds: []string{"space1", "unknown"},
		})
		require.NoError(t, err)
		require.Len(t, resp.Payloads, 2)
		assert.Equal(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, resp.Payloads[0].Status)
		assert.Equal(t, coordinatorproto.SpaceStatus_SpaceStatusNotExists, resp.Payloads[1].Status)
	})
	t.Run("deletion date", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)
		fx.coordinator.deletionPeriod = 30 * 24 * time.Hour

		requested := time.Now().Add(-time.Hour).Unix()
		stored := time.Now().Add(24 * time.Hour).Unix()
		fx.accountLimit.EXPECT().GetLimits(ctx, pubKey.Account()).Return(accountlimit.Limits{}, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "stored").Return(spacestatus.StatusEntry{
			SpaceId:              "stored",
			Identity:             pubKey.Account(),
			Status:               spacestatus.SpaceStatusDeletionPending,
			DeletionTimestamp:    requested,
			ToBeDeletedTimestamp: stored,
		}, nil)
		fx.spaceStatus.EXPECT().Status(ctx, "legacy").Return(spacestatus.StatusEntry{
			SpaceId:           "legacy",
			Identity:          pubKey.Account(),
			Status:            spacestatus.SpaceStatusDeletionPending,
			DeletionTimestamp: requested,
		}, nil)

		resp, err := fx.drpcHandler.SpaceStatusCheckMany(ctx, &coordinatorproto.SpaceStatusCheckManyRequest{
			SpaceIds: []string{"stored", "legacy"},
		})
		require.NoError(t, err)
		require.Len(t, resp.Payloads, 2)
		assert.Equal(t, stored, resp.Payloads[0].DeletionTimestamp)
		assert.Equal(t, time.Unix(requested, 0).Add(fx.coordinator.deletionPeriod).Unix(), resp.Payloads[1].DeletionTimestamp)
	})
}

func TestRpcHandler_EventLog(t *testing.T) {
	_, pubKey, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	pubKeyData, err := pubKey.Marshall()
	require.NoError(t, err)
	ctx = peer.CtxWithIdentity(ctx, pubKeyData)
	ctx = peer.CtxWithPeerId(ctx, "peer.addr")

	t.Run("success - return all items", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)

		fx.nodeConf.EXPECT().NodeTypes(gomock.Any()).Return([]nodeconf.NodeType{nodeconf.NodeTypeCoordinator}).AnyTimes()

		id1 := primitive.NewObjectID()
		id2 := primitive.NewObjectID()

		fx.aclEventLog.EXPECT().GetAfter(ctx, pubKey.Account(), "", uint32(0)).Return([]acleventlog.AclEventLogEntry{
			{
				Id:        &id1,
				Timestamp: 123,
				EntryType: acleventlog.EntryTypeSpaceReceipt,
			},
			{
				Id:          &id2,
				Timestamp:   124,
				EntryType:   acleventlog.EntryTypeSpaceAclAddRecord,
				AclChangeId: "acl1",
			},
		}, false, nil)

		out, err := fx.drpcHandler.AclEventLog(ctx, &coordinatorproto.AclEventLogRequest{
			AccountIdentity: pubKey.Account(),
		})
		require.NoError(t, err)

		require.Equal(t, 2, len(out.Records))
	})

	t.Run("success - return 1 item", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)

		fx.nodeConf.EXPECT().NodeTypes(gomock.Any()).Return([]nodeconf.NodeType{nodeconf.NodeTypeCoordinator}).AnyTimes()

		id1 := primitive.NewObjectID()
		id2 := primitive.NewObjectID()

		fx.aclEventLog.EXPECT().GetAfter(ctx, pubKey.Account(), id1.Hex(), uint32(0)).Return([]acleventlog.AclEventLogEntry{
			{
				Id:          &id2,
				Timestamp:   124,
				EntryType:   acleventlog.EntryTypeSpaceAclAddRecord,
				AclChangeId: "acl1",
			},
		}, false, nil)

		out, err := fx.drpcHandler.AclEventLog(ctx, &coordinatorproto.AclEventLogRequest{
			AccountIdentity: pubKey.Account(),
			AfterId:         id1.Hex(),
		})
		require.NoError(t, err)

		require.Equal(t, 1, len(out.Records))
	})

}

func TestRpcHandler_NetworkConfiguration(t *testing.T) {
	t.Run("fileV2 node type survives the nodeconf to proto mapping", func(t *testing.T) {
		fx := newFixture(t)
		defer fx.finish(t)

		fx.nodeConf.EXPECT().Configuration().Return(nodeconf.Configuration{
			Id:        "conf1",
			NetworkId: "testnetwork",
			Nodes: []nodeconf.Node{
				{
					PeerId:    "p1",
					Addresses: []string{"addr1"},
					Types:     []nodeconf.NodeType{nodeconf.NodeTypeFileV2},
				},
				{
					PeerId:    "p2",
					Addresses: []string{"addr2"},
					Types: []nodeconf.NodeType{
						nodeconf.NodeTypeCoordinator,
						nodeconf.NodeTypeFile,
						nodeconf.NodeTypeFileV2,
						nodeconf.NodeTypeTree,
						nodeconf.NodeTypeConsensus,
					},
				},
			},
			CreationTime: time.Now(),
		})

		resp, err := fx.drpcHandler.NetworkConfiguration(ctx, &coordinatorproto.NetworkConfigurationRequest{CurrentId: "otherId"})
		require.NoError(t, err)

		require.Len(t, resp.Nodes, 2)
		assert.Equal(t, []coordinatorproto.NodeType{coordinatorproto.NodeType_FileV2API}, resp.Nodes[0].Types)
		assert.Equal(t, []coordinatorproto.NodeType{
			coordinatorproto.NodeType_CoordinatorAPI,
			coordinatorproto.NodeType_FileAPI,
			coordinatorproto.NodeType_FileV2API,
			coordinatorproto.NodeType_TreeAPI,
			coordinatorproto.NodeType_ConsensusAPI,
		}, resp.Nodes[1].Types)
	})
}
