package db

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
)

// transientTransactionErrorLabel is attached by the mongo driver to errors
// that are safe to retry by re-running the whole transaction (e.g. a
// WriteConflict raised on a write inside a transaction). WithTransaction
// retries on this label automatically.
const transientTransactionErrorLabel = "TransientTransactionError"

// IsTransientTransactionError reports whether err is a transient mongo
// transaction error (such as a WriteConflict) that Tx/WithTransaction will
// retry. Callers that translate mongo errors into their own sentinel errors
// must propagate such errors unchanged, otherwise the retry cannot happen.
func IsTransientTransactionError(err error) bool {
	if err == nil {
		return false
	}
	// Both mongo.CommandError and mongo.WriteException expose HasErrorLabel.
	var labeler interface{ HasErrorLabel(string) bool }
	if errors.As(err, &labeler) {
		return labeler.HasErrorLabel(transientTransactionErrorLabel)
	}
	return false
}

const (
	txMinRetryPause = 5 * time.Millisecond
	txMaxRetryPause = 500 * time.Millisecond
)

const CName = "coordinator.db"

var log = logger.NewNamed(CName)

type Database interface {
	app.Component
	Db() *mongo.Database
	Tx(ctx context.Context, f func(txCtx mongo.SessionContext) error) error
}

func New() Database {
	return &database{}
}

type mongoProvider interface {
	GetMongo() Mongo
}

type txCommitKey struct{}

type txCommitCallbacks struct {
	fns []func()
}

type database struct {
	db *mongo.Database
}

func (d *database) Init(a *app.App) (err error) {
	conf := a.MustComponent("config").(mongoProvider).GetMongo()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(conf.Connect))
	if err != nil {
		return err
	}
	d.db = client.Database(conf.Database)
	return
}

func (d *database) Name() (name string) {
	return CName
}

func (d *database) Db() *mongo.Database {
	return d.db
}

func (d *database) Tx(ctx context.Context, f func(txCtx mongo.SessionContext) error) error {
	client := d.db.Client()
	var cbs txCommitCallbacks
	ctxWithCb := context.WithValue(ctx, txCommitKey{}, &cbs)
	err := client.UseSessionWithOptions(
		ctxWithCb,
		options.Session().SetDefaultReadConcern(readconcern.Majority()),
		func(sessCtx mongo.SessionContext) error {
			// WithTransaction transparently retries the whole callback on
			// transient errors (e.g. mongo WriteConflict, labeled
			// TransientTransactionError) and retries the commit on
			// UnknownTransactionCommitResult, with a safety deadline. This is
			// the mongo-recommended retry loop; without it a WriteConflict
			// under concurrency fails the caller instead of being retried.
			// The driver repeats the callback at once, so the pause is ours:
			// otherwise callers that wait for one document load the primary
			// with transactions that conflict again.
			var maxPause time.Duration
			_, txErr := sessCtx.WithTransaction(ctxWithCb, func(txCtx mongo.SessionContext) (interface{}, error) {
				cbs.fns = cbs.fns[:0]
				if maxPause > 0 {
					select {
					case <-txCtx.Done():
					case <-time.After(rand.N(maxPause)):
					}
				}
				maxPause = min(max(maxPause*3/2, txMinRetryPause), txMaxRetryPause)
				// without a primary the driver labels a cancelled operation as transient,
				// and WithTransaction would repeat it in a busy loop
				if ctxErr := txCtx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				return nil, f(txCtx)
			})
			return txErr
		})
	if err != nil {
		return err
	}
	for _, fn := range cbs.fns {
		fn()
	}
	return nil
}

// OnCommit registers fn to run after the enclosing Database.Tx commits.
// When ctx is not inside Database.Tx, fn runs immediately.
func OnCommit(ctx context.Context, fn func()) {
	if fn == nil {
		return
	}
	if cb, ok := ctx.Value(txCommitKey{}).(*txCommitCallbacks); ok && cb != nil {
		cb.fns = append(cb.fns, fn)
		return
	}
	fn()
}
