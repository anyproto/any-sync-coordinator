package syncgrants

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestCheckWrite(t *testing.T) {
	ctx := context.Background()
	baseUnix := uint64(1800000000)

	t.Run("open mode always allows", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeOpen, Enforced: false})
		require.NoError(t, fx.CheckWrite(ctx, "", "", OpSpaceMakeShareable))
		require.NoError(t, fx.CheckWrite(ctx, newAccountIdentity(t), "space.1", OpAclAddRecord))
	})

	t.Run("grants mode non-enforced records would_deny and allows", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: false})
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(baseUnix), 0).UTC() }

		alice := newAccountIdentity(t)
		require.NoError(t, fx.CheckWrite(ctx, "", "space.1", OpSpaceMakeShareable))
		require.NoError(t, fx.CheckWrite(ctx, alice, "space.1", OpAclAddRecord))
		require.NoError(t, fx.CheckWrite(ctx, alice, "", OpAclUploadInvite))

		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpSpaceMakeShareable}))
		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclAddRecord}))
		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclUploadInvite}))

		// Once granted, would_deny stops incrementing.
		_, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: alice,
			Source:   SourcePP,
			Revision: 1,
			Grants:   []*authproto.Grant{allSpacesGrant(baseUnix + 3600)},
		}})
		require.NoError(t, err)
		require.NoError(t, fx.CheckWrite(ctx, alice, "space.1", OpAclAddRecord))
		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclAddRecord}))
	})

	t.Run("grants mode enforced checks SyncWrite scope expiry and empty spaceId", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(baseUnix), 0).UTC() }

		alice := newAccountIdentity(t)
		bob := newAccountIdentity(t)
		carol := newAccountIdentity(t)

		// Missing identity -> ErrGrantRequired (code 1401).
		err := fx.CheckWrite(ctx, "", "space.1", OpAclAddRecord)
		require.ErrorIs(t, err, auth.ErrGrantRequired)
		assert.Equal(t, uint64(1401), rpcerr.Code(err))
		assert.True(t, auth.IsGrantDenied(err))
		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_denied_total", map[string]string{"op": OpAclAddRecord}))

		// FileWrite-only grant does not authorize coordinator SyncWrite operations.
		_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: alice,
			Source:   SourcePP,
			Revision: 1,
			Grants:   []*authproto.Grant{allSpacesGrant(baseUnix+3600, authproto.Permission_FileWrite)},
		}})
		require.NoError(t, err)
		require.ErrorIs(t, fx.CheckWrite(ctx, alice, "space.1", OpSpaceMakeShareable), auth.ErrGrantRequired)

		// Space-scoped SyncWrite covers listed space only, and never covers empty spaceId.
		_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 1,
			Grants:   []*authproto.Grant{spacesGrant(baseUnix+3600, []string{"space.1"}, authproto.Permission_SyncWrite)},
		}})
		require.NoError(t, err)
		require.NoError(t, fx.CheckWrite(ctx, bob, "space.1", OpAclUploadInvite))
		require.ErrorIs(t, fx.CheckWrite(ctx, bob, "space.2", OpAclUploadInvite), auth.ErrGrantRequired)
		require.ErrorIs(t, fx.CheckWrite(ctx, bob, "", OpAclUploadInvite), auth.ErrGrantRequired)

		// AllSpaces SyncWrite covers named spaces and empty spaceId.
		_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: carol,
			Source:   SourceAdmin,
			Revision: 1,
			Grants:   []*authproto.Grant{allSpacesGrant(baseUnix+3600, authproto.Permission_SyncWrite)},
		}})
		require.NoError(t, err)
		require.NoError(t, fx.CheckWrite(ctx, carol, "space.1", OpAclUploadInvite))
		require.NoError(t, fx.CheckWrite(ctx, carol, "", OpAclUploadInvite))

		// Expired grant is denied.
		_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: carol,
			Source:   SourceAdmin,
			Revision: 2,
			Grants:   []*authproto.Grant{allSpacesGrant(baseUnix, authproto.Permission_SyncWrite)},
		}})
		require.NoError(t, err)
		require.ErrorIs(t, fx.CheckWrite(ctx, carol, "space.1", OpAclUploadInvite), auth.ErrGrantRequired)
	})

	t.Run("observe mode never denies on DB or decode errors while enforced fails closed", func(t *testing.T) {
		corruptDoc := func(t *testing.T, fx *storeFixture, id string) {
			t.Helper()
			_, err := fx.db.Db().Collection(fx.Config().EffectiveCollName()).InsertOne(ctx, bson.D{
				{Key: "identity", Value: id},
				{Key: "source", Value: SourcePP},
				{Key: "grants", Value: "corrupt-not-an-array"},
				{Key: "revision", Value: int64(1)},
			})
			require.NoError(t, err)
		}

		fxObserve := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: false})
		alice := newAccountIdentity(t)
		corruptDoc(t, fxObserve, alice)

		// Decode error in observe mode allows all gated ops and increments check_errors_total without polluting would_deny_total.
		require.NoError(t, fxObserve.CheckWrite(ctx, alice, "space.1", OpSpaceMakeShareable))
		require.NoError(t, fxObserve.CheckWrite(ctx, alice, "space.1", OpAclAddRecord))
		require.NoError(t, fxObserve.CheckWrite(ctx, alice, "space.1", OpAclUploadInvite))
		assert.Equal(t, 1.0, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpSpaceMakeShareable}))
		assert.Equal(t, 1.0, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpAclAddRecord}))
		assert.Equal(t, 1.0, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpAclUploadInvite}))
		assert.Zero(t, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpSpaceMakeShareable}))
		assert.Zero(t, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclAddRecord}))
		assert.Zero(t, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclUploadInvite}))

		// Query error (cancelled context) in observe mode also allows and increments check_errors_total.
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(t, fxObserve.CheckWrite(cancelledCtx, newAccountIdentity(t), "space.1", OpAclAddRecord))
		assert.Equal(t, 2.0, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpAclAddRecord}))
		assert.Zero(t, readCounterValue(t, fxObserve.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclAddRecord}))

		// Enforced mode increments check_errors_total and fails closed on the same decode error.
		fxEnforced := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		corruptDoc(t, fxEnforced, alice)
		require.Error(t, fxEnforced.CheckWrite(ctx, alice, "space.1", OpAclAddRecord))
		assert.Equal(t, 1.0, readCounterValue(t, fxEnforced.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpAclAddRecord}))

		// Unreachable/hanging Mongo in observe mode bounds lookup via 2s timeout (overridden to 50ms in test) and fails open.
		fxHung := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: false})
		sgHung := fxHung.SyncGrants.(*syncGrants)
		assert.Equal(t, 2*time.Second, sgHung.observeLookupTimeout)
		sgHung.observeLookupTimeout = 50 * time.Millisecond

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		stopLn := make(chan struct{})
		t.Cleanup(func() {
			close(stopLn)
			_ = ln.Close()
		})
		go func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					<-stopLn
					_ = c.Close()
				}(conn)
			}
		}()

		hungClient, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://"+ln.Addr().String()).SetDirect(true))
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = hungClient.Disconnect(ctx)
		})
		sgHung.coll = hungClient.Database("hung_db").Collection(fxHung.Config().EffectiveCollName())

		start := time.Now()
		require.NoError(t, fxHung.CheckWrite(ctx, alice, "", OpAclUploadInvite))
		assert.Less(t, time.Since(start), time.Second)
		assert.Equal(t, 1.0, readCounterValue(t, fxHung.metric.Registry(), "coordinator_sync_grants_check_errors_total", map[string]string{"op": OpAclUploadInvite}))
		assert.Zero(t, readCounterValue(t, fxHung.metric.Registry(), "coordinator_sync_grants_would_deny_total", map[string]string{"op": OpAclUploadInvite}))
	})
}
