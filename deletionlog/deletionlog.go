//go:generate mockgen -destination mock_deletionlog/mock_deletionlog.go github.com/anyproto/any-sync-coordinator/deletionlog DeletionLog
package deletionlog

import (
	"context"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/db"
)

const CName = "coordinator.deletionLog"

var log = logger.NewNamed(CName)

const (
	collName     = "deletionLog"
	defaultLimit = 1000
)

func New() DeletionLog {
	return new(deletionLog)
}

type DeletionLog interface {
	GetAfter(ctx context.Context, afterId string, limit uint32) (records []Record, hasMore bool, err error)
	// Last returns the record with the highest id, the one that the nodes read last
	Last(ctx context.Context) (rec Record, err error)
	Add(ctx context.Context, spaceId, fileGroup string, status Status) (id string, err error)
	AddOwnershipChange(ctx context.Context, spaceId, fileGroup, aclRecordId string) (id string, err error)
	app.ComponentRunnable
}

type Record struct {
	Id          *primitive.ObjectID `bson:"_id,omitempty"`
	SpaceId     string              `bson:"spaceId"`
	FileGroup   string              `bson:"fileGroup"`
	Status      Status              `bson:"status"`
	AclRecordId string              `bson:"aclRecordId,omitempty"`
}

type Status int32

const (
	StatusOk              = Status(coordinatorproto.DeletionLogRecordStatus_Ok)
	StatusRemovePrepare   = Status(coordinatorproto.DeletionLogRecordStatus_RemovePrepare)
	StatusRemove          = Status(coordinatorproto.DeletionLogRecordStatus_Remove)
	StatusOwnershipChange = Status(coordinatorproto.DeletionLogRecordStatus_OwnershipChange)
)

type deletionLog struct {
	coll *mongo.Collection
}

func (d *deletionLog) Init(a *app.App) (err error) {
	d.coll = a.MustComponent(db.CName).(db.Database).Db().Collection(collName)
	return
}

func (d *deletionLog) Name() (name string) {
	return CName
}

func (d *deletionLog) Run(ctx context.Context) error {
	_ = d.coll.Database().CreateCollection(ctx, collName)
	return nil
}

type findIdGt struct {
	Id struct {
		Gt primitive.ObjectID `bson:"$gt"`
	} `bson:"_id"`
}

var sortById = bson.D{{"_id", 1}}

func (d *deletionLog) GetAfter(ctx context.Context, afterId string, limit uint32) (records []Record, hasMore bool, err error) {
	if limit == 0 || limit > defaultLimit {
		limit = defaultLimit
	}
	// fetch one more item to detect a hasMore
	limit += 1

	var q any

	if afterId != "" {
		var qGt findIdGt
		if qGt.Id.Gt, err = primitive.ObjectIDFromHex(afterId); err != nil {
			return
		}
		q = qGt
	} else {
		q = bson.D{}
	}
	it, err := d.coll.Find(ctx, q, options.Find().SetSort(sortById).SetLimit(int64(limit)))
	if err != nil {
		return
	}
	defer func() {
		_ = it.Close(ctx)
	}()
	records = make([]Record, 0, limit)
	for it.Next(ctx) {
		var rec Record
		if err = it.Decode(&rec); err != nil {
			return
		}
		records = append(records, rec)
	}
	if len(records) == int(limit) {
		records = records[:len(records)-1]
		hasMore = true
	}
	return
}

func (d *deletionLog) Last(ctx context.Context) (rec Record, err error) {
	err = d.coll.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{"_id", -1}})).Decode(&rec)
	return
}

func (d *deletionLog) Add(ctx context.Context, spaceId, fileGroup string, status Status) (id string, err error) {
	rec := Record{
		SpaceId:   spaceId,
		Status:    status,
		FileGroup: fileGroup,
	}
	res, err := d.coll.InsertOne(ctx, rec)
	if err != nil {
		return
	}
	return res.InsertedID.(primitive.ObjectID).Hex(), nil
}

func (d *deletionLog) AddOwnershipChange(ctx context.Context, spaceId, fileGroup, aclRecordId string) (id string, err error) {
	rec := Record{
		SpaceId:     spaceId,
		Status:      StatusOwnershipChange,
		AclRecordId: aclRecordId,
		FileGroup:   fileGroup,
	}
	res, err := d.coll.InsertOne(ctx, rec)
	if err != nil {
		return
	}
	return res.InsertedID.(primitive.ObjectID).Hex(), nil
}

func (d *deletionLog) Close(_ context.Context) (err error) {
	return nil
}
