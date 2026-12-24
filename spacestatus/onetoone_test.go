package spacestatus

import (
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/deletionlog"
)

// oneToOneSpaces are the spaces of an account that signed its 1-1 space before the other member did
type oneToOneSpaces struct {
	tech, regular, oneToOne string
	first, second           crypto.PubKey
	// headerType of the 1-1 space
	headerType string
}

// newOneToOneSpaces registers the spaces under new ids: the deletion log outlives a fixture
func (fx *fixture) newOneToOneSpaces(t *testing.T, headerType string) oneToOneSpaces {
	id := primitive.NewObjectID().Hex()
	s := oneToOneSpaces{
		tech:       "tech." + id,
		regular:    "regular." + id,
		oneToOne:   "onetoone." + id,
		first:      newIdentity(t),
		second:     newIdentity(t),
		headerType: headerType,
	}
	require.NoError(t, fx.NewStatus(ctx, s.tech, s.first, SpaceTypeTech, anyTechSpaceType, false))
	require.NoError(t, fx.NewStatus(ctx, s.regular, s.first, SpaceTypeRegular, anySpaceType, false))
	require.NoError(t, fx.signOneToOne(s, s.first))
	require.NoError(t, fx.signOneToOne(s, s.second))
	return s
}

func (fx *fixture) signOneToOne(s oneToOneSpaces, member crypto.PubKey) error {
	return fx.NewStatus(ctx, s.oneToOne, member, SpaceTypeOneToOne, s.headerType, false)
}

// setDeletion puts the space in deletion as a coordinator that did not spare 1-1 spaces did
func (fx *fixture) setDeletion(t *testing.T, spaceId string, payloadType coordinatorproto.DeletionPayloadType, deleted, toBeDeleted time.Time) {
	_, err := fx.SpaceStatus.(*spaceStatus).setStatus(ctx, StatusChange{
		DeletionPayloadType:  payloadType,
		DeletionPayload:      []byte("payload"),
		Status:               SpaceStatusDeletionPending,
		DeletionTimestamp:    deleted.Unix(),
		ToBeDeletedTimestamp: toBeDeleted.Unix(),
		SpaceId:              spaceId,
	}, SpaceStatusCreated)
	require.NoError(t, err)
}

func (fx *fixture) requireStatus(t *testing.T, spaceId string, status int) {
	entry, err := fx.Status(ctx, spaceId)
	require.NoError(t, err)
	require.Equal(t, status, entry.Status, spaceId)
}

// requireLiveOneToOne checks that the 1-1 space is as it was signed, and that the other member can use it
func (fx *fixture) requireLiveOneToOne(t *testing.T, s oneToOneSpaces) {
	entry, err := fx.Status(ctx, s.oneToOne)
	require.NoError(t, err)
	require.Equal(t, StatusEntry{
		SpaceId:    s.oneToOne,
		Identity:   s.first.Account(),
		Type:       SpaceTypeOneToOne,
		HeaderType: s.headerType,
		Status:     SpaceStatusCreated,
	}, entry)
	require.NoError(t, fx.signOneToOne(s, s.second))
}

// logged returns what the deletion log tells the nodes about the space, in their order
func (fx *fixture) logged(t *testing.T, spaceId string) (statuses []deletionlog.Status) {
	log := fx.SpaceStatus.(*spaceStatus).db.Db().Collection("deletionLog")
	cur, err := log.Find(ctx, bson.M{"spaceId": spaceId}, options.Find().SetSort(bson.M{"_id": 1}))
	require.NoError(t, err)
	var records []deletionlog.Record
	require.NoError(t, cur.All(ctx, &records))
	for _, record := range records {
		statuses = append(statuses, record.Status)
	}
	return statuses
}

func TestSpaceStatus_OneToOneAccountDelete(t *testing.T) {
	deletion := func(s oneToOneSpaces) AccountDeletion {
		return AccountDeletion{DeletionPayload: []byte("payload"), AccountInfo: AccountInfo{Identity: s.first}}
	}
	t.Run("the deletion of the account that signed a 1-1 space first keeps the space", func(t *testing.T) {
		fx := newFixture(t, 0, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, oneToOneSpaceType)

		_, err := fx.AccountDelete(ctx, deletion(s))
		require.NoError(t, err)
		fx.requireStatus(t, s.tech, SpaceStatusDeletionPending)
		fx.requireStatus(t, s.regular, SpaceStatusDeletionPending)
		fx.requireLiveOneToOne(t, s)

		fx.Run()
		require.Eventually(t, func() bool {
			entries, err := fx.StatusMany(ctx, []string{s.tech, s.regular})
			return err == nil && entries[s.tech].Status == SpaceStatusDeleted && entries[s.regular].Status == SpaceStatusDeleted
		}, 5*time.Second, 10*time.Millisecond)
		fx.requireLiveOneToOne(t, s)
		assert.Empty(t, fx.logged(t, s.oneToOne))
	})
	t.Run("the revert of an account deletion leaves the 1-1 space alone", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		// the header type is stored only since it was added to the document
		s := fx.newOneToOneSpaces(t, "")

		_, err := fx.AccountDelete(ctx, deletion(s))
		require.NoError(t, err)
		require.NoError(t, fx.AccountRevertDeletion(ctx, AccountInfo{Identity: s.first}))
		fx.requireStatus(t, s.regular, SpaceStatusCreated)
		fx.requireLiveOneToOne(t, s)
		assert.Empty(t, fx.logged(t, s.oneToOne))
	})
	t.Run("the revert takes back a 1-1 space that an earlier version put in deletion", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		now := time.Now()
		fx.setDeletion(t, s.oneToOne, coordinatorproto.DeletionPayloadType_Account, now, now.Add(time.Hour))

		_, err := fx.AccountDelete(ctx, deletion(s))
		require.NoError(t, err)
		require.NoError(t, fx.AccountRevertDeletion(ctx, AccountInfo{Identity: s.first}))
		fx.requireLiveOneToOne(t, s)
	})
}
