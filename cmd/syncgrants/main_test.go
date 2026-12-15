package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

type stubBatchStore struct {
	errOnCall int
	calls     int
}

func (s *stubBatchStore) StoredRevision(_ context.Context, _ string, _ string) (uint64, error) {
	return 0, nil
}

func (s *stubBatchStore) Set(_ context.Context, entries []*coordinatorproto.AccountGrantsEntry) ([]*coordinatorproto.AccountGrantsResult, error) {
	s.calls++
	if s.calls == s.errOnCall {
		return nil, assert.AnError
	}
	res := make([]*coordinatorproto.AccountGrantsResult, len(entries))
	for i := range entries {
		res[i] = &coordinatorproto.AccountGrantsResult{
			Status:         coordinatorproto.AccountGrantsStatus_GrantsStale,
			StoredRevision: 99,
		}
	}
	return res, nil
}

func newTestConfigFile(t *testing.T, seedSpace bool) (cfgPath, dbName string) {
	t.Helper()
	ctx := context.Background()
	dbName = fmt.Sprintf("coordinator_unittest_grantscli_%d", time.Now().UnixNano())
	cfgPath = filepath.Join(t.TempDir(), "coordinator.yml")
	content := fmt.Sprintf("mongo:\n  connect: mongodb://localhost:27017\n  database: %s\nsyncGrants:\n  mode: grants\n", dbName)
	require.NoError(t, os.WriteFile(cfgPath, []byte(content), 0o600))

	if seedSpace {
		client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
		require.NoError(t, err)
		_, err = client.Database(dbName).Collection(spacesCollName).InsertOne(ctx, bson.D{{Key: "_id", Value: "space.seed"}})
		require.NoError(t, err)
		require.NoError(t, client.Disconnect(ctx))
	}

	t.Cleanup(func() {
		client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
		if err == nil {
			_ = client.Database(dbName).Drop(ctx)
			_ = client.Disconnect(ctx)
		}
	})
	return cfgPath, dbName
}

func randomAccount(t *testing.T) string {
	t.Helper()
	_, pub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	return pub.Account()
}

func TestCLI_SetGetAndClear(t *testing.T) {
	ctx := context.Background()
	cfgPath, _ := newTestConfigFile(t, true)
	alice := randomAccount(t)
	bob := randomAccount(t)

	var out bytes.Buffer
	err := run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "24h"}, &out)
	require.NoError(t, err)
	assert.Contains(t, out.String(), "applied admin grants for 1 account(s)")

	out.Reset()
	err = run(ctx, []string{"get", "-c", cfgPath, "--identity", alice}, &out)
	require.NoError(t, err)

	var rows []rowView
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	require.Len(t, rows, 1)
	assert.Equal(t, alice, rows[0].Identity)
	assert.Equal(t, "admin", rows[0].Source)
	require.Len(t, rows[0].Grants, 1)
	assert.Equal(t, []string{"syncWrite", "fileWrite"}, rows[0].Grants[0].Perms)
	assert.True(t, rows[0].Grants[0].AllSpaces)
	firstRev := rows[0].Revision
	assert.NotZero(t, firstRev)

	// Clear advances revision monotonically and leaves empty grants tombstone.
	out.Reset()
	err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--clear"}, &out)
	require.NoError(t, err)

	out.Reset()
	err = run(ctx, []string{"-c", cfgPath, "get", "--identity", alice}, &out)
	require.NoError(t, err)
	rows = nil
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	require.Len(t, rows, 1)
	assert.Greater(t, rows[0].Revision, firstRev)
	assert.Empty(t, rows[0].Grants)

	// Batch set via --identities-file with RFC3339 --valid-until and --spaces.
	idFile := filepath.Join(t.TempDir(), "ids.txt")
	require.NoError(t, os.WriteFile(idFile, []byte(fmt.Sprintf("# comment\n%s\n\n%s\n", alice, bob)), 0o600))

	out.Reset()
	err = run(ctx, []string{
		"-c", cfgPath,
		"set",
		"--identities-file", idFile,
		"--perms", "syncWrite",
		"--spaces", "space.b,space.a",
		"--valid-until", "2030-01-01T00:00:00Z",
	}, &out)
	require.NoError(t, err)

	out.Reset()
	err = run(ctx, []string{"-c", cfgPath, "get", "--identity", bob}, &out)
	require.NoError(t, err)
	rows = nil
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Grants, 1)
	assert.Equal(t, []string{"syncWrite"}, rows[0].Grants[0].Perms)
	assert.False(t, rows[0].Grants[0].AllSpaces)
	assert.Equal(t, []string{"space.a", "space.b"}, rows[0].Grants[0].Spaces)
	assert.Equal(t, uint64(1893456000), rows[0].Grants[0].ValidUntil)

	// Unexpected trailing positional arguments fail closed.
	out.Reset()
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "1h", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "get", "--identity", alice, "extra"}, &out), "unexpected arguments")
}

func TestCLI_CohortSubcommands(t *testing.T) {
	ctx := context.Background()
	cfgPath, dbName := newTestConfigFile(t, false)
	alice := randomAccount(t)
	late := randomAccount(t)

	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
	require.NoError(t, err)
	defer func() {
		_ = client.Disconnect(ctx)
	}()
	spacesColl := client.Database(dbName).Collection(spacestatus.DefaultSpacesCollName)
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "tech.alice"},
		{Key: "identity", Value: alice},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	var out bytes.Buffer
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "snapshot"}, &out))
	assert.Contains(t, out.String(), "cohort snapshot frozen (1 account(s))")

	// Late account inserted after snapshot must not receive grants on cohort grant/apply.
	_, err = spacesColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "tech.late"},
		{Key: "identity", Value: late},
		{Key: "type", Value: spacestatus.SpaceTypeTech},
		{Key: "status", Value: spacestatus.SpaceStatusCreated},
	})
	require.NoError(t, err)

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "grant", "--valid-until", "2030-01-01T00:00:00Z"}, &out))
	assert.Contains(t, out.String(), "applied transition grants for 1 cohort account(s)")

	// Same validUntil succeeds without --force; different validUntil refuses unless --force is passed.
	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "grant", "--valid-until", "2030-01-01T00:00:00Z"}, &out))
	out.Reset()
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "apply", "--valid-until", "2030-06-01T00:00:00Z"}, &out), "--force")

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "apply", "--valid-until", "2030-06-01T00:00:00Z", "--force"}, &out))
	assert.Contains(t, out.String(), "applied transition grants for 1 cohort account(s)")

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "get", "--identity", alice}, &out))
	var rows []rowView
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	require.Len(t, rows, 1)
	assert.Equal(t, "transition", rows[0].Source)
	require.Len(t, rows[0].Grants, 1)
	assert.True(t, rows[0].Grants[0].AllSpaces)

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "get", "--identity", late}, &out))
	rows = nil
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	assert.Empty(t, rows)

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "drop"}, &out))
	assert.Contains(t, out.String(), "dropped transition cohort")

	// Dropping again when _meta is absent fails closed instead of silently dropping.
	out.Reset()
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "drop"}, &out), "_meta sentinel not found")

	// After cohort drop, deleting alice's tech space and running cohort reconcile tombstones alice's transition grant.
	_, err = spacesColl.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "tech.alice"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: spacestatus.SpaceStatusDeleted}}}},
	)
	require.NoError(t, err)

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "reconcile"}, &out))
	assert.Contains(t, out.String(), "reconciled transition grants: tombstoned 1 of 1 active account(s)")

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "get", "--identity", alice}, &out))
	rows = nil
	require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
	require.Len(t, rows, 1)
	assert.Empty(t, rows[0].Grants)

	// Missing expiry on cohort grant/apply does not mention --clear; unexpected trailing args fail closed.
	out.Reset()
	err = run(ctx, []string{"-c", cfgPath, "cohort", "grant"}, &out)
	require.EqualError(t, err, "either --valid-until or --ttl is required")
	err = run(ctx, []string{"-c", cfgPath, "cohort", "apply"}, &out)
	require.EqualError(t, err, "either --valid-until or --ttl is required")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "snapshot", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "grant", "--ttl", "1h", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "apply", "--ttl", "1h", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "reconcile", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "drop", "extra"}, &out), "unexpected arguments")
}

func TestCLI_FlagValidationBatchReportingAndEmptyDBGuard(t *testing.T) {
	ctx := context.Background()
	alice := randomAccount(t)
	bob := randomAccount(t)
	carol := randomAccount(t)

	t.Run("rejects --clear combined with --perms or --spaces", func(t *testing.T) {
		cfgPath, _ := newTestConfigFile(t, true)
		var out bytes.Buffer

		err := run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--clear", "--perms", "syncWrite"}, &out)
		require.ErrorContains(t, err, "cannot combine --clear")

		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--clear", "--spaces", "space.1"}, &out)
		require.ErrorContains(t, err, "cannot combine --clear")
	})

	t.Run("rejects implausible --valid-until timestamps unless --allow-past", func(t *testing.T) {
		cfgPath, _ := newTestConfigFile(t, true)
		var out bytes.Buffer

		// YYYYMMDD mistake (20271231 is in 1970).
		err := run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "20271231"}, &out)
		require.ErrorContains(t, err, "must be in the future")

		// Past RFC3339 timestamp.
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "2020-01-01T00:00:00Z"}, &out)
		require.ErrorContains(t, err, "must be in the future")

		// Year >= 2100 or millisecond unix timestamp.
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "4102444800"}, &out)
		require.ErrorContains(t, err, "2100-01-01")
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "1893456000000"}, &out)
		require.ErrorContains(t, err, "2100-01-01")
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "2100-01-01T00:00:00Z"}, &out)
		require.ErrorContains(t, err, "2100-01-01")

		// Sub-second or negative --ttl values are rejected so expiration never truncates to now.
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "500ms"}, &out)
		require.ErrorContains(t, err, ">= 1s")
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "-5s"}, &out)
		require.ErrorContains(t, err, ">= 1s")

		// --allow-past permits past timestamps for tests while still enforcing < year 2100.
		err = run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--valid-until", "1700000000", "--allow-past"}, &out)
		require.NoError(t, err)
	})

	t.Run("reports all non-Applied entries in a batch", func(t *testing.T) {
		cfgPath, _ := newTestConfigFile(t, true)
		var out bytes.Buffer

		// Seed alice and carol at revision 50, leaving bob unset.
		require.NoError(t, run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "1h", "--revision", "50"}, &out))
		require.NoError(t, run(ctx, []string{"-c", cfgPath, "set", "--identity", carol, "--ttl", "1h", "--revision", "50"}, &out))

		idFile := filepath.Join(t.TempDir(), "batch.txt")
		require.NoError(t, os.WriteFile(idFile, []byte(fmt.Sprintf("%s\n%s\n%s\n", alice, bob, carol)), 0o600))

		// Attempt batch set at stale revision 10: alice and carol both fail as GrantsStale while bob applies.
		out.Reset()
		err := run(ctx, []string{"-c", cfgPath, "set", "--identities-file", idFile, "--ttl", "2h", "--revision", "10"}, &out)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "2 of 3 entries not applied")
		assert.Contains(t, err.Error(), alice)
		assert.Contains(t, err.Error(), carol)

		// Verify bob (the valid middle sibling) was still applied.
		out.Reset()
		require.NoError(t, run(ctx, []string{"-c", cfgPath, "get", "--identity", bob}, &out))
		var rows []rowView
		require.NoError(t, json.Unmarshal(out.Bytes(), &rows))
		require.Len(t, rows, 1)
		assert.Equal(t, uint64(10), rows[0].Revision)
	})

	t.Run("refuses empty database unless --allow-empty-db is passed", func(t *testing.T) {
		cfgPath, dbName := newTestConfigFile(t, false)
		var out bytes.Buffer

		err := run(ctx, []string{"-c", cfgPath, "set", "--identity", alice, "--ttl", "1h"}, &out)
		require.ErrorContains(t, err, "0 documents in \"spaces\" collection")

		err = run(ctx, []string{"-c", cfgPath, "get", "--identity", alice}, &out)
		require.ErrorContains(t, err, "0 documents in \"spaces\" collection")

		// Verify no collections were created in the empty/mistyped database.
		client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
		require.NoError(t, err)
		defer func() {
			_ = client.Disconnect(ctx)
		}()
		colls, err := client.Database(dbName).ListCollectionNames(ctx, bson.D{})
		require.NoError(t, err)
		assert.Empty(t, colls)

		// Passing --allow-empty-db overrides the guard.
		require.NoError(t, run(ctx, []string{"-c", cfgPath, "set", "--allow-empty-db", "--identity", alice, "--ttl", "1h"}, &out))
		out.Reset()
		require.NoError(t, run(ctx, []string{"--allow-empty-db", "-c", cfgPath, "get", "--identity", alice}, &out))
	})

	t.Run("prints earlier chunk non-Applied item failures before returning a later chunk DB error", func(t *testing.T) {
		var out bytes.Buffer
		store := &stubBatchStore{errOnCall: 2}
		err := applyAdminBatches(ctx, store, adminBatchArgs{
			out:        &out,
			identities: []string{alice, bob},
			revision:   10,
			nowMs:      100,
			chunkSize:  1,
		})
		require.ErrorIs(t, err, assert.AnError)
		assert.Contains(t, err.Error(), alice)
		assert.Contains(t, out.String(), alice)
		assert.Contains(t, out.String(), "GrantsStale")
	})
}
