package spacestatus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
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

// newOneToOneSpaces registers the spaces under new ids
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

// setDeletion puts the space in deletion whatever its type
func (fx *fixture) setDeletion(t *testing.T, spaceId string, payloadType coordinatorproto.DeletionPayloadType, period time.Duration) {
	now := time.Now()
	_, err := fx.SpaceStatus.(*spaceStatus).setStatus(ctx, StatusChange{
		DeletionPayloadType:  payloadType,
		DeletionPayload:      []byte("payload"),
		Status:               SpaceStatusDeletionPending,
		DeletionTimestamp:    now.Unix(),
		ToBeDeletedTimestamp: now.Add(period).Unix(),
		SpaceId:              spaceId,
	}, SpaceStatusCreated)
	require.NoError(t, err)
}

// sweep looks for spaces in deletion once, as the deleter does in every period
func (fx *fixture) sweep(t *testing.T) {
	require.NoError(t, fx.sweeper().delete(ctx))
}

func (fx *fixture) sweeper() *spaceDeleter {
	deleter := fx.delayed.SpaceDeleter.(*spaceDeleter)
	deleter.spaces, deleter.deleter = fx.delayed.spaces, fx.delayed.delSender
	return deleter
}

// recordFinished returns the ids of the spaces that the next sweeps try to end the deletion of
func (fx *fixture) recordFinished() (finished *[]string) {
	finished = new([]string)
	finish := fx.delayed.delSender
	fx.delayed.delSender = func(ctx context.Context, entry *StatusEntry) error {
		*finished = append(*finished, entry.SpaceId)
		return finish(ctx, entry)
	}
	return finished
}

// addLaterRecord adds a record as another coordinator does, under an id that sorts after the ids of this one
func (fx *fixture) addLaterRecord(t *testing.T, spaceId string, status deletionlog.Status) (id primitive.ObjectID) {
	id = primitive.NewObjectIDFromTimestamp(time.Now().Add(time.Minute))
	_, err := fx.deletionLog().InsertOne(ctx, deletionlog.Record{Id: &id, SpaceId: spaceId, Status: status})
	require.NoError(t, err)
	return id
}

func (fx *fixture) deletionLog() *mongo.Collection {
	return fx.SpaceStatus.(*spaceStatus).db.Db().Collection("deletionLog")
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
	cur, err := fx.deletionLog().Find(ctx, bson.M{"spaceId": spaceId}, options.Find().SetSort(bson.M{"_id": 1}))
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
	t.Run("the revert takes back a 1-1 space that is in deletion", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		fx.setDeletion(t, s.oneToOne, coordinatorproto.DeletionPayloadType_Account, time.Hour)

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
	for name, tc := range map[string]struct {
		headerType    string
		payloadType   coordinatorproto.DeletionPayloadType
		period        time.Duration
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
				fx.setDeletion(t, spaceId, tc.payloadType, tc.period)
			}
			// the account of the member that signed first is in deletion, or deleted for good
			if tc.payloadType == account {
				fx.setDeletion(t, s.tech, account, tc.period)
				if tc.period < 0 {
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
	t.Run("spaces whose documents have no end of the period: one is purged, the 1-1 space is restored", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		for _, spaceId := range []string{s.oneToOne, s.regular} {
			fx.setDeletion(t, spaceId, account, time.Hour)
			_, err := fx.delayed.spaces.UpdateByID(ctx, spaceId, bson.M{
				"$unset": bson.M{"toBeDeletedTimestamp": ""},
				"$set":   bson.M{"deletionTimestamp": time.Now().Add(-48 * time.Hour).Unix()},
			})
			require.NoError(t, err)
		}
		// a restore that has to wait shows how often a run tries it
		later := fx.addLaterRecord(t, s.tech, deletionlog.StatusOk)
		finished := fx.recordFinished()

		fx.sweep(t)
		assert.Equal(t, []string{s.oneToOne, s.regular}, *finished)
		fx.requireStatus(t, s.regular, SpaceStatusDeleted)

		_, err := fx.deletionLog().DeleteOne(ctx, bson.M{"_id": later})
		require.NoError(t, err)
		fx.sweep(t)
		fx.requireLiveOneToOne(t, s)
	})
	for name, tc := range map[string]struct {
		status       deletionlog.Status
		ofOtherSpace bool
	}{
		"its own deletion":          {deletionlog.StatusRemovePrepare, false},
		"an older restore of it":    {deletionlog.StatusOk, false},
		"a record of another space": {deletionlog.StatusOk, true},
	} {
		t.Run("a 1-1 space waits while the nodes would read the restore before "+name, func(t *testing.T) {
			fx := newFixture(t, 1, 0)
			defer fx.Finish(t)
			s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
			fx.setDeletion(t, s.oneToOne, account, time.Hour)
			spaceId := s.oneToOne
			if tc.ofOtherSpace {
				spaceId = s.tech
			}
			later := fx.addLaterRecord(t, spaceId, tc.status)

			fx.sweep(t)
			fx.requireStatus(t, s.oneToOne, SpaceStatusDeletionPending)
			assert.Equal(t, deletionlog.StatusRemovePrepare, fx.logged(t, s.oneToOne)[0])
			if tc.ofOtherSpace {
				assert.Len(t, fx.logged(t, s.oneToOne), 1)
			} else {
				assert.Len(t, fx.logged(t, s.oneToOne), 2, "the restore that waits is in the log")
			}

			_, err := fx.deletionLog().DeleteOne(ctx, bson.M{"_id": later})
			require.NoError(t, err)
			fx.sweep(t)
			fx.requireLiveOneToOne(t, s)
		})
	}
	t.Run("the first restore that has to wait ends the restores, but not the run", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s, other := fx.newOneToOneSpaces(t, anyOneToOneSpaceType), fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		for _, spaceId := range []string{s.oneToOne, other.oneToOne, s.regular} {
			fx.setDeletion(t, spaceId, account, -time.Minute)
		}
		fx.addLaterRecord(t, s.tech, deletionlog.StatusOk)
		finished := fx.recordFinished()

		fx.sweep(t)
		require.Len(t, *finished, 2)
		assert.Equal(t, s.regular, (*finished)[1])
		fx.requireStatus(t, s.regular, SpaceStatusDeleted)
		fx.requireStatus(t, s.oneToOne, SpaceStatusDeletionPending)
		fx.requireStatus(t, other.oneToOne, SpaceStatusDeletionPending)
	})
	t.Run("purges that use up the time of a run keep no 1-1 space from being restored", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s, other := fx.newOneToOneSpaces(t, anyOneToOneSpaceType), fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		for _, spaceId := range []string{s.regular, other.regular, s.oneToOne} {
			fx.setDeletion(t, spaceId, account, -time.Minute)
		}
		runCtx, endRun := context.WithCancel(ctx)
		defer endRun()
		sweeper := fx.sweeper()
		var purges int
		sweeper.deleter = func(ctx context.Context, entry *StatusEntry) error {
			if entry.Type != SpaceTypeOneToOne {
				purges++
				endRun()
			}
			return fx.delayed.delSender(ctx, entry)
		}

		require.ErrorIs(t, sweeper.delete(runCtx), context.Canceled)
		assert.Equal(t, 1, purges, "a run that is out of time tries no more spaces")
		fx.requireLiveOneToOne(t, s)
	})
	t.Run("a run restores every 1-1 space, also after one that fails", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		var spaces []oneToOneSpaces
		for range 3 {
			s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
			fx.setDeletion(t, s.oneToOne, account, time.Hour)
			spaces = append(spaces, s)
		}
		var failed string
		sweeper := fx.sweeper()
		sweeper.deleter = func(ctx context.Context, entry *StatusEntry) error {
			if failed == "" {
				failed = entry.SpaceId
				return errUnreadable
			}
			return fx.delayed.delSender(ctx, entry)
		}

		require.NoError(t, sweeper.delete(ctx))
		for _, s := range spaces {
			if s.oneToOne == failed {
				fx.requireStatus(t, s.oneToOne, SpaceStatusDeletionPending)
			} else {
				fx.requireLiveOneToOne(t, s)
			}
		}
		fx.sweep(t)
		for _, s := range spaces {
			fx.requireLiveOneToOne(t, s)
		}
	})
	t.Run("a restore that can't read the deletion log writes nothing", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		fx.setDeletion(t, s.oneToOne, account, time.Hour)
		status := fx.SpaceStatus.(*spaceStatus)
		status.deletionLog = unreadableLog{status.deletionLog}

		require.ErrorIs(t, fx.delayed.delSender(ctx, &StatusEntry{SpaceId: s.oneToOne, Type: SpaceTypeOneToOne}), errUnreadable)
		fx.requireStatus(t, s.oneToOne, SpaceStatusDeletionPending)
		assert.Equal(t, []deletionlog.Status{deletionlog.StatusRemovePrepare}, fx.logged(t, s.oneToOne))
	})
	t.Run("a 1-1 space that another coordinator restored stays as it is", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)

		require.ErrorIs(t, fx.delayed.delSender(ctx, &StatusEntry{SpaceId: s.oneToOne, Type: SpaceTypeOneToOne}), coordinatorproto.ErrSpaceIsCreated)
		fx.requireLiveOneToOne(t, s)
		assert.Empty(t, fx.logged(t, s.oneToOne))
	})
	t.Run("a deleted 1-1 space stays deleted: the nodes removed it", func(t *testing.T) {
		fx := newFixture(t, 1, 0)
		defer fx.Finish(t)
		s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)
		fx.setDeletion(t, s.oneToOne, account, -time.Hour)
		fx.finalDelete(t, s.oneToOne, SpaceStatusDeletionPending)

		fx.sweep(t)
		fx.requireStatus(t, s.oneToOne, SpaceStatusDeleted)
		assert.NotContains(t, fx.logged(t, s.oneToOne), deletionlog.StatusOk)
	})
}

var errUnreadable = errors.New("the deletion log can't be read")

// unreadableLog takes records but does not tell the last one
type unreadableLog struct {
	deletionlog.DeletionLog
}

func (l unreadableLog) Last(context.Context) (deletionlog.Record, error) {
	return deletionlog.Record{}, errUnreadable
}

func TestSpaceStatus_OneToOneChangeStatus(t *testing.T) {
	fx := newFixture(t, 1, 0)
	defer fx.Finish(t)
	s := fx.newOneToOneSpaces(t, anyOneToOneSpaceType)

	for _, member := range []crypto.PubKey{s.first, s.second} {
		_, err := fx.ChangeStatus(ctx, StatusChange{
			DeletionPayload: []byte("payload"),
			Identity:        member,
			SpaceId:         s.oneToOne,
			Status:          SpaceStatusDeletionPending,
		})
		require.ErrorIs(t, err, coordinatorproto.ErrUnexpected)
	}
	fx.requireLiveOneToOne(t, s)
	assert.Empty(t, fx.logged(t, s.oneToOne))
}

func TestSpaceStatus_EmptySpaceId(t *testing.T) {
	fx := newFixture(t, 2, 0)
	defer fx.Finish(t)
	_, owner, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	require.NoError(t, fx.NewStatus(ctx, "live", owner, SpaceTypeRegular, anySpaceType, false))
	require.NoError(t, fx.NewStatus(ctx, "pending", owner, SpaceTypeRegular, anySpaceType, false))
	fx.setDeletion(t, "pending", coordinatorproto.DeletionPayloadType_Confirm, time.Hour)

	_, err = fx.Status(ctx, "")
	require.ErrorIs(t, err, coordinatorproto.ErrSpaceNotExists)
	for _, status := range []int{SpaceStatusDeletionPending, SpaceStatusCreated} {
		_, err = fx.ChangeStatus(ctx, StatusChange{DeletionPayload: []byte("payload"), Identity: owner, Status: status})
		require.ErrorIs(t, err, coordinatorproto.ErrUnexpected)
	}
	fx.requireStatus(t, "live", SpaceStatusCreated)
	fx.requireStatus(t, "pending", SpaceStatusDeletionPending)
}
