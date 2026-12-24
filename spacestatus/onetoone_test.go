package spacestatus

import (
	"slices"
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

// sweep looks for spaces in deletion once, as the deleter does in every period
func (fx *fixture) sweep(t *testing.T) {
	require.NoError(t, (&spaceDeleter{spaces: fx.delayed.spaces, deleter: fx.delayed.delSender}).delete(ctx))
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
		assert.Equal(t, []deletionlog.Status{deletionlog.StatusRemovePrepare, deletionlog.StatusOk}, fx.logged(t, s.oneToOne))
	})
}

func TestSpaceStatus_OneToOneSweep(t *testing.T) {
	const (
		account = coordinatorproto.DeletionPayloadType_Account
		confirm = coordinatorproto.DeletionPayloadType_Confirm
	)
	fromNow := func(d time.Duration) time.Time { return time.Now().Add(d) }

	for name, tc := range map[string]struct {
		headerType    string
		payloadType   coordinatorproto.DeletionPayloadType
		toBeDeletedIn time.Duration
		regularStatus int
	}{
		"in its deletion period":                 {anyOneToOneSpaceType, account, time.Hour, SpaceStatusDeletionPending},
		"after its deletion period":              {oneToOneSpaceType, account, -time.Minute, SpaceStatusDeleted},
		"after its period, header type not kept": {"", account, -time.Minute, SpaceStatusDeleted},
		"deleted on its own, period not ended":   {anyOneToOneSpaceType, confirm, time.Hour, SpaceStatusDeletionPending},
		"deleted on its own, after that period":  {anyOneToOneSpaceType, confirm, -time.Minute, SpaceStatusDeleted},
	} {
		t.Run("a 1-1 space in deletion is restored: "+name, func(t *testing.T) {
			fx := newFixture(t, 1, 0)
			defer fx.Finish(t)
			s := fx.newOneToOneSpaces(t, tc.headerType)
			for _, spaceId := range []string{s.oneToOne, s.regular} {
				fx.setDeletion(t, spaceId, tc.payloadType, fromNow(-time.Hour), fromNow(tc.toBeDeletedIn))
			}
			// the account of the member that signed first is in deletion, or deleted for good
			if tc.payloadType == account {
				fx.setDeletion(t, s.tech, account, fromNow(-time.Hour), fromNow(tc.toBeDeletedIn))
				if tc.toBeDeletedIn < 0 {
					fx.finalDelete(t, s.tech, SpaceStatusDeletionPending)
				}
			}
			require.ErrorIs(t, fx.signOneToOne(s, s.second), coordinatorproto.ErrSpaceIsDeleted)

			fx.sweep(t)
			fx.requireLiveOneToOne(t, s)
			restored := []deletionlog.Status{deletionlog.StatusRemovePrepare, deletionlog.StatusOk}
			assert.Equal(t, restored, fx.logged(t, s.oneToOne))
			fx.requireStatus(t, s.regular, tc.regularStatus)

			// there is nothing left to restore
			fx.sweep(t)
			assert.Equal(t, restored, fx.logged(t, s.oneToOne))
		})
	}
	t.Run("a 1-1 space that was put in deletion a moment ago is restored", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		fx.setDeletion(t, s.oneToOne, account, time.Now(), fromNow(time.Hour))

		fx.sweep(t)
		fx.requireLiveOneToOne(t, s)
	})
	for name, ofOtherSpace := range map[string]bool{"its own deletion": false, "a record of another space": true} {
		t.Run("a 1-1 space waits while the nodes would read the restore before "+name, func(t *testing.T) {
			fx := newFixture(t, 1, 0)
			defer fx.Finish(t)
			s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
			fx.setDeletion(t, s.oneToOne, account, fromNow(-time.Hour), fromNow(-time.Minute))
			// another coordinator added the record under an id that sorts after the ids of this one for
			// the next seconds, and a node has read it
			later := primitive.NewObjectIDFromTimestamp(fromNow(3 * time.Second))
			record := deletionlog.Record{Id: &later, SpaceId: s.oneToOne, Status: deletionlog.StatusRemovePrepare}
			if ofOtherSpace {
				record.SpaceId, record.Status = s.regular, deletionlog.StatusOk
			}
			status := fx.SpaceStatus.(*spaceStatus)
			_, err := status.db.Db().Collection("deletionLog").InsertOne(ctx, record)
			require.NoError(t, err)

			fx.sweep(t)
			fx.requireStatus(t, s.oneToOne, SpaceStatusDeletionPending)
			assert.NotContains(t, fx.logged(t, s.oneToOne), deletionlog.StatusOk)

			time.Sleep(time.Until(later.Timestamp().Add(time.Second)))
			fx.sweep(t)
			fx.requireLiveOneToOne(t, s)
			records, _, err := status.deletionLog.GetAfter(ctx, later.Hex(), 0)
			require.NoError(t, err)
			require.Len(t, records, 1)
			assert.Equal(t, s.oneToOne, records[0].SpaceId)
			assert.Equal(t, deletionlog.StatusOk, records[0].Status)
		})
	}
	t.Run("a deleted 1-1 space stays deleted: the nodes removed it", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		fx.setDeletion(t, s.oneToOne, account, fromNow(-time.Hour), fromNow(-time.Hour))
		fx.finalDelete(t, s.oneToOne, SpaceStatusDeletionPending)

		fx.sweep(t)
		fx.requireStatus(t, s.oneToOne, SpaceStatusDeleted)
		assert.False(t, slices.Contains(fx.logged(t, s.oneToOne), deletionlog.StatusOk))
	})
}

func TestSpaceStatus_OneToOneChangeStatus(t *testing.T) {
	fx := newFixture(t, 1, 0)
	defer fx.Finish(t)
	s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)

	_, err := fx.ChangeStatus(ctx, StatusChange{
		DeletionPayload: []byte("payload"),
		Identity:        s.first,
		SpaceId:         s.oneToOne,
		Status:          SpaceStatusDeletionPending,
	})
	require.ErrorIs(t, err, coordinatorproto.ErrUnexpected)
	fx.requireLiveOneToOne(t, s)
	assert.Empty(t, fx.logged(t, s.oneToOne))
}
