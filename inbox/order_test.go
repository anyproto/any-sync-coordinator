package inbox

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.uber.org/mock/gomock"
)

// newCoordinator starts the inbox service of a coordinator with its own clock.
func newCoordinator(t *testing.T, now func() time.Time) *fixture {
	fx := newFixture(t)
	t.Cleanup(func() { fx.Finish(t) })
	fx.subscribe.EXPECT().NotifyAllPeers(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	fx.InboxService.(*inbox).now = now
	return fx
}

func clock(diff time.Duration) func() time.Time {
	return func() time.Time { return time.Now().Add(diff) }
}

// storeReleased stores a message the way released coordinators do: only with an id, made by their own driver.
func storeReleased(t *testing.T, fx *fixture, msg *InboxMessage, id primitive.ObjectID) {
	_, err := fx.db.Db().Collection(fx.conf.GetInbox().CollName).InsertOne(ctx, bson.M{
		"_id":        id,
		"packetType": msg.PacketType,
		"packet":     msg.Packet,
	})
	require.NoError(t, err)
}

func messageWithBody(t *testing.T, receiver crypto.PubKey, sender crypto.PrivKey, body string) *InboxMessage {
	msg, err := makeMessage(receiver, sender)
	require.NoError(t, err)
	msg.Packet.Payload.Body = []byte(body)
	msg.Packet.SenderSignature, err = sender.Sign(msg.Packet.Payload.Body)
	require.NoError(t, err)
	return msg
}

// fetchAll fetches like the released clients: the id of the last message is the next offset.
func fetchAll(t *testing.T, fx *fixture, receiverCtx context.Context, offset string) (bodies []string, newOffset string) {
	for {
		res, err := fx.InboxFetch(receiverCtx, offset)
		require.NoError(t, err)
		for _, msg := range res.Messages {
			// any-sync-sdk compares offsets as strings and never saves a smaller one
			require.Greater(t, msg.Id.Hex(), offset)
			offset = msg.Id.Hex()
			bodies = append(bodies, string(msg.Packet.Payload.Body))
		}
		if !res.HasMore {
			return bodies, offset
		}
	}
}

func TestInbox_FetchAfterGreaterId(t *testing.T) {
	now := time.Now()
	sameSecond := primitive.NewObjectIDFromTimestamp(now)
	copy(sameSecond[4:9], []byte{0xff, 0xff, 0xff, 0xff, 0xff})

	for name, otherId := range map[string]primitive.ObjectID{
		"other coordinator in the same second":  sameSecond,
		"other coordinator with a faster clock": primitive.NewObjectIDFromTimestamp(now.Add(time.Hour)),
	} {
		t.Run(name, func(t *testing.T) {
			fx := newCoordinator(t, func() time.Time { return now })
			senderCtx, _, sender := newIdentityCtx()
			receiverCtx, receiver, _ := newIdentityCtx()

			require.NoError(t, fx.InboxAddMessage(senderCtx, messageWithBody(t, receiver, sender, "own")))
			storeReleased(t, fx, messageWithBody(t, receiver, sender, "other"), otherId)
			bodies, offset := fetchAll(t, fx, receiverCtx, "")
			require.Equal(t, []string{"own", "other"}, bodies)

			for i := range 3 {
				body := fmt.Sprint(i)
				require.NoError(t, fx.InboxAddMessage(senderCtx, messageWithBody(t, receiver, sender, body)))
				bodies, offset = fetchAll(t, fx, receiverCtx, offset)
				require.Equal(t, []string{body}, bodies)
			}
		})
	}
}

func TestInbox_StoredMessages(t *testing.T) {
	slow := newCoordinator(t, clock(-time.Hour))
	senderCtx, _, sender := newIdentityCtx()
	receiverCtx, receiver, _ := newIdentityCtx()

	count := slow.conf.GetInbox().FetchLimit * 2
	ids := make([]primitive.ObjectID, count)
	expected := make([]string, count)
	for i := range count {
		ids[i] = primitive.NewObjectIDFromTimestamp(time.Now().Add(time.Duration(i) * time.Minute))
		expected[i] = fmt.Sprint(i)
	}
	for i, id := range slices.Backward(ids) {
		storeReleased(t, slow, messageWithBody(t, receiver, sender, expected[i]), id)
	}
	require.NoError(t, slow.InboxAddMessage(senderCtx, messageWithBody(t, receiver, sender, "new")))
	expected = append(expected, "new")

	bodies, _ := fetchAll(t, slow, receiverCtx, "")
	assert.Equal(t, expected, bodies)
	bodies, _ = fetchAll(t, slow, receiverCtx, ids[4].Hex())
	assert.Equal(t, expected[5:], bodies)
}

// The slow coordinator has read the last id when the fast one stores a message and the client fetches it.
func TestInbox_StoreDuringAdd(t *testing.T) {
	for name, tc := range map[string]struct{ before, released []string }{
		"empty inbox":     {},
		"stored messages": {before: []string{"first", "second"}},
		"another message of a released coordinator": {released: []string{"released"}},
	} {
		t.Run(name, func(t *testing.T) {
			var (
				once     sync.Once
				lastRead = make(chan struct{})
				resume   = make(chan struct{})
			)
			var wg sync.WaitGroup
			finishSlow := sync.OnceFunc(func() {
				close(resume)
				wg.Wait()
			})
			defer finishSlow()
			slow := newCoordinator(t, func() time.Time {
				once.Do(func() {
					close(lastRead)
					<-resume
				})
				return time.Now()
			})
			fastTime := time.Now()
			fast := newCoordinator(t, func() time.Time {
				fastTime = fastTime.Add(time.Hour)
				return fastTime
			})
			slowSenderCtx, _, slowSender := newIdentityCtx()
			fastSenderCtx, _, fastSender := newIdentityCtx()
			receiverCtx, receiver, _ := newIdentityCtx()
			for _, body := range tc.before {
				require.NoError(t, fast.InboxAddMessage(fastSenderCtx, messageWithBody(t, receiver, fastSender, body)))
			}

			slowMsg := messageWithBody(t, receiver, slowSender, "slow")
			added := make(chan error, 1)
			wg.Go(func() { added <- slow.InboxAddMessage(slowSenderCtx, slowMsg) })
			select {
			case <-lastRead:
			case err := <-added:
				require.FailNow(t, "added before the last id was read", "%v", err)
			}
			for _, body := range tc.released {
				id := primitive.NewObjectIDFromTimestamp(fastTime.Add(24 * time.Hour))
				storeReleased(t, fast, messageWithBody(t, receiver, fastSender, body), id)
			}
			fastErr := fast.InboxAddMessage(fastSenderCtx, messageWithBody(t, receiver, fastSender, "fast"))
			res, fetchErr := fast.InboxFetch(receiverCtx, "")
			finishSlow()
			require.NoError(t, fastErr)
			require.NoError(t, fetchErr)
			require.Len(t, res.Messages, len(tc.before)+len(tc.released)+1)
			offset := res.Messages[len(res.Messages)-1].Id.Hex()

			require.NoError(t, <-added)
			bodies, _ := fetchAll(t, fast, receiverCtx, offset)
			assert.Equal(t, []string{"slow"}, bodies)
			bodies, _ = fetchAll(t, fast, receiverCtx, "")
			assert.Equal(t, slices.Concat(tc.before, tc.released, []string{"fast", "slow"}), bodies)
		})
	}
}

// A sender that is gone before the commit gets an error, so its message must not stay.
func TestInbox_AddCancelled(t *testing.T) {
	fx := newCoordinator(t, time.Now)
	senderCtx, _, sender := newIdentityCtx()
	receiverCtx, receiver, _ := newIdentityCtx()
	senderCtx, cancel := context.WithCancel(senderCtx)
	defer cancel()
	fx.InboxService.(*inbox).db = cancelBeforeCommit{Database: fx.db, cancel: cancel}

	require.ErrorIs(t, fx.InboxAddMessage(senderCtx, messageWithBody(t, receiver, sender, "gone")), context.Canceled)
	bodies, _ := fetchAll(t, fx, receiverCtx, "")
	assert.Empty(t, bodies)
}

type cancelBeforeCommit struct {
	db.Database
	cancel func()
}

func (d cancelBeforeCommit) Tx(ctx context.Context, f func(txCtx mongo.SessionContext) error) error {
	return d.Database.Tx(ctx, func(txCtx mongo.SessionContext) error {
		err := f(txCtx)
		if err == nil {
			d.cancel()
		}
		return err
	})
}

// A client skips messages after a scan of the _id index, or after a read of a message that a failover rolls back.
// Neither can be provoked here, so the test looks at the query.
func TestInbox_FetchQuery(t *testing.T) {
	fx := newCoordinator(t, time.Now)
	receiverCtx, receiver, _ := newIdentityCtx()
	var profile struct{ Was int }
	require.NoError(t, fx.db.Db().RunCommand(ctx, bson.M{"profile": 2}).Decode(&profile))
	defer func() {
		require.NoError(t, fx.db.Db().RunCommand(ctx, bson.M{"profile": profile.Was}).Err())
	}()

	offset := primitive.NewObjectID()
	_, err := fx.InboxFetch(receiverCtx, offset.Hex())
	require.NoError(t, err)

	var query struct {
		Command struct {
			Hint        string
			ReadConcern struct{ Level string } `bson:"readConcern"`
		}
	}
	require.NoError(t, fx.db.Db().Collection("system.profile").FindOne(ctx, bson.M{"command.filter": bson.D{
		{Key: "packet.receiverIdentity", Value: receiver.Account()},
		{Key: "_id", Value: bson.M{"$gt": offset}},
	}}).Decode(&query))
	assert.Equal(t, receiverIndexName, query.Command.Hint)
	assert.Equal(t, "majority", query.Command.ReadConcern.Level)
}

func TestInbox_ConcurrentCoordinators(t *testing.T) {
	const perCoordinator = 10
	senderCtx, _, sender := newIdentityCtx()
	receiverCtx, receiver, _ := newIdentityCtx()

	var (
		wg       sync.WaitGroup
		expected []string
		fetched  []string
		offset   string
	)
	coordinators := []*fixture{
		newCoordinator(t, clock(0)),
		newCoordinator(t, clock(-time.Hour)),
		newCoordinator(t, clock(time.Hour)),
	}
	for i, fx := range coordinators {
		for j := range perCoordinator {
			body := fmt.Sprint(i, j)
			expected = append(expected, body)
			msg := messageWithBody(t, receiver, sender, body)
			wg.Go(func() { assert.NoError(t, fx.InboxAddMessage(senderCtx, msg)) })
		}
	}
	defer wg.Wait()
	stored := make(chan struct{})
	go func() {
		wg.Wait()
		close(stored)
	}()

	for done := false; !done; {
		select {
		case <-stored:
			done = true
		default:
		}
		var bodies []string
		bodies, offset = fetchAll(t, coordinators[0], receiverCtx, offset)
		fetched = append(fetched, bodies...)
	}
	assert.ElementsMatch(t, expected, fetched)
}

func TestNextId(t *testing.T) {
	now := time.Now()
	older := primitive.NewObjectIDFromTimestamp(now.Add(-time.Second))
	assert.Equal(t, now.Unix(), nextId(now, primitive.NilObjectID).Timestamp().Unix())
	assert.Equal(t, now.Unix(), nextId(now, older).Timestamp().Unix())

	for lastHex, prefix := range map[string]string{
		"ff0000000000000000000000": "ff00000000000001",
		"ff000000000000ffffffffff": "ff00000000000100",
		"ff000000ffffffffffffffff": "ff00000100000000",
	} {
		last, err := strToObjId(lastHex)
		require.NoError(t, err)
		id := nextId(now, last)
		assert.Equal(t, prefix, id.Hex()[:len(prefix)])
		// the rest is our own
		assert.NotEqual(t, id, nextId(now, last))
	}
}

func TestInbox_ReservedCollName(t *testing.T) {
	a := new(app.App)
	a.Register(reservedNameConfig{})
	require.ErrorContains(t, New().Init(a), "reserved")
}

type reservedNameConfig struct{ config }

func (reservedNameConfig) GetInbox() Config { return Config{CollName: locksCollName} }
