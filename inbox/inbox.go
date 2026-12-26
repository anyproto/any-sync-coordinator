//go:generate mockgen -destination mock_inbox/mock_inbox.go github.com/anyproto/any-sync-coordinator/inbox InboxService
package inbox

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/subscribe"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.uber.org/zap"
)

const CName = "common.inbox"

const (
	defaultCollName   = "inboxMessages"
	defaultFetchLimit = 1000
)

// locksCollName names the collection with a document for each account that got a message.
// Every transaction that stores a message for the account writes to its document.
const locksCollName = "inboxLock"

// receiverIndexName is the name that the driver gives to an index with these keys, as in existing databases.
const receiverIndexName = "packet.receiverIdentity_1__id_1"

var log = logger.NewNamed(CName)

var (
	ErrSomeError = errors.New("some error")
)

func New() InboxService {
	return &inbox{now: time.Now}
}

type InboxService interface {
	InboxAddMessage(ctx context.Context, msg *InboxMessage) (err error)
	InboxFetch(ctx context.Context, offset string) (result *InboxFetchResult, err error)
	app.ComponentRunnable
}
type inboxConfigProvider interface {
	GetInbox() Config
}
type inbox struct {
	db               db.Database
	coll             *mongo.Collection
	locks            *mongo.Collection
	ctx              context.Context
	ctxCancel        context.CancelFunc
	subscribeService subscribe.SubscribeService
	conf             Config
	now              func() time.Time
}

func (s *inbox) Init(a *app.App) (err error) {
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	s.conf = a.MustComponent("config").(inboxConfigProvider).GetInbox()

	if s.conf.CollName == "" {
		s.conf.CollName = defaultCollName
		log.Warn("using default inbox collection name", zap.String("collName", defaultCollName))
	}
	if s.conf.CollName == locksCollName {
		return fmt.Errorf("invalid inbox.collName %q: reserved", locksCollName)
	}
	if s.conf.FetchLimit == 0 {
		s.conf.FetchLimit = defaultFetchLimit
		log.Warn("using default fetch limit for inbox fetch", zap.Int("fetchLimit", defaultFetchLimit))
	}

	s.db = a.MustComponent(db.CName).(db.Database)
	// a client keeps the id of a fetched message as its offset, so it must not get one that a failover can roll back
	s.coll = s.db.Db().Collection(s.conf.CollName, options.Collection().SetReadConcern(readconcern.Majority()))
	s.locks = s.db.Db().Collection(locksCollName)
	s.subscribeService = a.MustComponent(subscribe.CName).(subscribe.SubscribeService)
	return
}

func (s *inbox) Name() (name string) {
	return CName
}

func (s *inbox) Run(ctx context.Context) error {
	_ = s.db.Db().CreateCollection(ctx, locksCollName)
	_, err := s.coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{bson.E{Key: "packet.receiverIdentity", Value: 1}, bson.E{Key: "_id", Value: 1}},
		Options: options.Index().SetName(receiverIndexName),
	})
	if err != nil {
		return err
	}

	s.runStreamListener(s.ctx)
	return nil
}

func (s *inbox) Close(_ context.Context) (err error) {
	s.ctxCancel()
	return nil
}

func verifyInboxMessageSignature(ctx context.Context, msg *InboxMessage) (err error) {
	accountPubKey, err := peer.CtxPubKey(ctx)
	if err != nil {
		err = fmt.Errorf("%w, failed to get pub key from ctx", coordinatorproto.ErrUnexpected)
		return
	}
	if msg == nil {
		err = fmt.Errorf("%w, empty inbox message", coordinatorproto.ErrInboxMessageVerifyFailed)
		return
	}

	verified, err := accountPubKey.Verify(msg.Packet.Payload.Body, msg.Packet.SenderSignature)
	if err != nil {
		err = fmt.Errorf("%w, Verify() failed unexpectedly", coordinatorproto.ErrInboxMessageVerifyFailed)
		return
	}

	if !verified {
		err = fmt.Errorf("%w, signature doesn't match", coordinatorproto.ErrInboxMessageVerifyFailed)
		return
	}

	return nil
}

// InboxAddMessage stores a message with an id greater than the ids of all messages the receiver already has.
// Clients fetch from the last id they processed, so a message stored with a smaller id would never reach them.
func (s *inbox) InboxAddMessage(ctx context.Context, msg *InboxMessage) (err error) {
	err = verifyInboxMessageSignature(ctx, msg)
	if err != nil {
		return
	}

	msg.Packet.Payload.Timestamp = time.Now().Unix()
	return s.db.Tx(ctx, func(txCtx mongo.SessionContext) error {
		last, err := s.lastId(txCtx, msg.Packet.ReceiverIdentity)
		if err != nil {
			return err
		}
		msg.Id = nextId(s.now(), last)
		// Two transactions that store a message for one receiver do not see each other's message. The write
		// to the receiver's document makes them conflict, so the later one runs again and sees the first.
		_, err = s.locks.UpdateOne(txCtx,
			bson.M{"_id": msg.Packet.ReceiverIdentity},
			bson.M{"$inc": bson.M{"rev": 1}},
			options.Update().SetUpsert(true),
		)
		if err != nil {
			return err
		}
		_, err = s.coll.InsertOne(txCtx, msg)
		return err
	})
}

// lastId returns the greatest message id of the receiver, a zero one if there are no messages.
func (s *inbox) lastId(ctx context.Context, receiverIdentity string) (primitive.ObjectID, error) {
	var last InboxMessage
	err := s.coll.FindOne(ctx,
		bson.M{"packet.receiverIdentity": receiverIdentity},
		options.FindOne().SetSort(bson.M{"_id": -1}).SetProjection(bson.M{"_id": 1}),
	).Decode(&last)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = nil
	}
	return last.Id, err
}

// nextId makes an id that is greater than last, whatever clock last was made with.
func nextId(now time.Time, last primitive.ObjectID) primitive.ObjectID {
	id := primitive.NewObjectIDFromTimestamp(now)
	if bytes.Compare(id[:], last[:]) <= 0 {
		// go just over the first 8 bytes of last, the time and most of the process part;
		// the other 4 stay ours, so ids for different receivers hardly ever collide
		binary.BigEndian.PutUint64(id[:8], binary.BigEndian.Uint64(last[:8])+1)
	}
	return id
}

type matchPipeline struct {
	Match struct {
		OT string `bson:"operationType"`
	} `bson:"$match"`
}

func (s *inbox) runStreamListener(ctx context.Context) (err error) {
	var mp matchPipeline
	mp.Match.OT = "insert"
	stream, err := s.coll.Watch(ctx, []matchPipeline{mp})
	if err != nil {
		return
	}
	go s.streamListener(stream)
	return
}

func (s *inbox) streamListener(stream *mongo.ChangeStream) {
	for stream.Next(context.Background()) {
		var res streamResult
		if err := stream.Decode(&res); err != nil {
			// mongo driver maintains connections and handles reconnects so that the stream will work as usual in these cases
			// here we have an unexpected error and should stop any operations to avoid an inconsistent state between db and cache
			log.Fatal("stream decode error:", zap.Error(err))
		}
		receiver := string(res.InboxMessage.Packet.ReceiverIdentity)
		log.Debug("stream receiver", zap.String("r", receiver))

		s.subscribeService.NotifyAllPeers(coordinatorproto.NotifyEventType_InboxNewMessageEvent, receiver, []byte(res.DocumentKey.Id))
	}
}

type streamResult struct {
	DocumentKey struct {
		Id string `bson:"_id"`
	} `bson:"documentKey"`
	InboxMessage InboxMessage `bson:"fullDocument"`
}

type InboxFetchResult struct {
	Messages []*InboxMessage
	HasMore  bool
}

func strToObjId(strId string) (objectID primitive.ObjectID, err error) {
	objectID, err = primitive.ObjectIDFromHex(strId)
	if err != nil {
		err = fmt.Errorf("failed to convert %s to objectId: %w", strId, err)
		return
	}

	return
}

// Fetches <= FetchLimit+1 amount of messages from inbox.
// If len(messages) > FetchLimit, sets `HasMore` to true.
func (s *inbox) InboxFetch(ctx context.Context, offset string) (result *InboxFetchResult, err error) {
	result = new(InboxFetchResult)
	accountPubKey, err := peer.CtxPubKey(ctx)
	if err != nil {
		log.Error("failed to get account pub key")
		return nil, err
	}
	receiverIdentity := accountPubKey.Account()
	filter := bson.D{bson.E{Key: "packet.receiverIdentity", Value: receiverIdentity}}

	if offset != "" {
		objectId, errOffset := strToObjId(offset)
		if errOffset != nil {
			return nil, errOffset
		}

		filter = append(filter, bson.E{Key: "_id", Value: bson.D{bson.E{Key: "$gt", Value: objectId}}})
	}

	var messages []*InboxMessage
	sort := bson.D{bson.E{Key: "_id", Value: 1}}

	// Mongo may prefer the index of _id. A scan of it passes the ids of other receivers, so it can be
	// beyond the place of a message stored meanwhile and still return the next one.
	opts := options.Find().SetSort(sort).SetLimit(int64(s.conf.FetchLimit + 1)).SetHint(receiverIndexName)
	cursor, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		log.Warn("no new messages", zap.String("offset", offset))
		return
	}
	defer cursor.Close(ctx)

	if err = cursor.All(ctx, &messages); err != nil {
		err = fmt.Errorf("error decoding inbox messages: %w", err)
		return
	}

	hasMore := (len(messages) > s.conf.FetchLimit)
	result.HasMore = hasMore
	result.Messages = messages
	if hasMore {
		result.Messages = result.Messages[:len(result.Messages)-1]
	}

	return
}
