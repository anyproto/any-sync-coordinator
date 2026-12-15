package syncgrants

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
}
