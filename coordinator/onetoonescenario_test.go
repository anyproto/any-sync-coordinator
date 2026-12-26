package coordinator

import (
	"context"
	"testing"

	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

func TestOneToOneScenario_AccountDeletion(t *testing.T) {
	n := newNetwork(t, roomyLimits)
	leaving, staying := newAccount(t), newAccount(t)
	tech, own := newTechSpace(t, leaving), newSpace(t, leaving, testAnySpaceType, "")
	require.NoError(t, n.sign(leaving, tech, false))
	require.NoError(t, n.sign(leaving, own, false))
	require.NoError(t, n.sign(staying, newTechSpace(t, staying), false))
	payload, err := spacepayloads.StoragePayloadForOneToOneSpaceWithType(leaving.SignKey, staying.SignKey.GetPublic(), spacepayloads.SpaceTypeOneToOneAny)
	require.NoError(t, err)
	oneToOne := space{id: payload.SpaceHeaderWithId.Id, header: payload.SpaceHeaderWithId.RawHeader, root: payload.AclWithId}
	// the account that leaves is the one the space is stored under
	require.NoError(t, n.sign(leaving, oneToOne, false))
	require.NoError(t, n.sign(staying, oneToOne, false))

	requireLive := func() {
		assert.Equal(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, n.statusCheck(staying, oneToOne.id).Status)
		require.NoError(t, n.signOnly(staying, oneToOne, false))
	}
	requireLeft := func() {
		require.ErrorIs(t, n.signOnly(leaving, oneToOne, false), coordinatorproto.ErrAccountIsDeleted)
	}
	require.ErrorIs(t, n.deleteByStatusChange(leaving, oneToOne.id), coordinatorproto.ErrUnexpected)
	requireLive()
	require.NoError(t, n.deleteAccount(leaving))
	assert.Equal(t, spacestatus.SpaceStatusDeletionPending, n.status(own.id).Status)
	requireLive()
	requireLeft()
	n.endDeletionPeriod(own.id)
	n.endDeletionPeriod(tech.id)
	requireLive()
	requireLeft()

	records, _, err := n.c.deletionLog.GetAfter(context.Background(), "", 0)
	require.NoError(t, err)
	for _, record := range records {
		assert.NotEqual(t, oneToOne.id, record.SpaceId, "the nodes are told to delete the 1-1 space")
	}
}
