package db

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-sync/app"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestIsTransientTransactionError(t *testing.T) {
	writeConflict := mongo.CommandError{
		Code:    112,
		Name:    "WriteConflict",
		Message: "Please retry your operation or multi-document transaction.",
		Labels:  []string{transientTransactionErrorLabel},
	}

	t.Run("nil", func(t *testing.T) {
		assert.False(t, IsTransientTransactionError(nil))
	})
	t.Run("command error with label", func(t *testing.T) {
		assert.True(t, IsTransientTransactionError(writeConflict))
	})
	t.Run("wrapped command error with label", func(t *testing.T) {
		assert.True(t, IsTransientTransactionError(fmt.Errorf("syncWithPeer: %w", writeConflict)))
	})
	t.Run("write exception with label", func(t *testing.T) {
		we := mongo.WriteException{Labels: []string{transientTransactionErrorLabel}}
		assert.True(t, IsTransientTransactionError(we))
	})
	t.Run("command error without label", func(t *testing.T) {
		other := mongo.CommandError{Code: 11000, Name: "DuplicateKey"}
		assert.False(t, IsTransientTransactionError(other))
	})
	t.Run("plain error", func(t *testing.T) {
		assert.False(t, IsTransientTransactionError(errors.New("boom")))
	})
	t.Run("no documents", func(t *testing.T) {
		assert.False(t, IsTransientTransactionError(mongo.ErrNoDocuments))
	})
}

func TestDatabase_TxCancelled(t *testing.T) {
	a := new(app.App)
	d := New()
	a.Register(noServerConfig{}).Register(d)
	require.NoError(t, d.Init(a))
	defer func() { _ = d.Db().Client().Disconnect(context.Background()) }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls int
	err := d.Tx(ctx, func(mongo.SessionContext) error {
		if calls++; calls > 1 {
			return errors.New("repeated for a caller that is gone")
		}
		cancel()
		return mongo.CommandError{Labels: []string{transientTransactionErrorLabel}}
	})
	require.ErrorIs(t, err, context.Canceled)
}

type noServerConfig struct{}

func (noServerConfig) Init(*app.App) error { return nil }
func (noServerConfig) Name() string        { return "config" }
func (noServerConfig) GetMongo() Mongo {
	return Mongo{Connect: "mongodb://127.0.0.1:1", Database: "none"}
}
