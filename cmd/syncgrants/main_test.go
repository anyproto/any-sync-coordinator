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

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

func newTestConfigFile(t *testing.T) (cfgPath, dbName string) {
	t.Helper()
	ctx := context.Background()
	dbName = fmt.Sprintf("coordinator_unittest_grantscli_%d", time.Now().UnixNano())
	cfgPath = filepath.Join(t.TempDir(), "coordinator.yml")
	content := fmt.Sprintf("mongo:\n  connect: mongodb://localhost:27017\n  database: %s\nsyncGrants:\n  mode: grants\n", dbName)
	require.NoError(t, os.WriteFile(cfgPath, []byte(content), 0o600))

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
	cfgPath, _ := newTestConfigFile(t)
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
	cfgPath, dbName := newTestConfigFile(t)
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

	out.Reset()
	require.NoError(t, run(ctx, []string{"-c", cfgPath, "cohort", "apply", "--valid-until", "2030-06-01T00:00:00Z"}, &out))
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

	// Missing expiry on cohort grant/apply does not mention --clear; unexpected trailing args fail closed.
	out.Reset()
	err = run(ctx, []string{"-c", cfgPath, "cohort", "grant"}, &out)
	require.EqualError(t, err, "either --valid-until or --ttl is required")
	err = run(ctx, []string{"-c", cfgPath, "cohort", "apply"}, &out)
	require.EqualError(t, err, "either --valid-until or --ttl is required")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "snapshot", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "grant", "--ttl", "1h", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "apply", "--ttl", "1h", "extra"}, &out), "unexpected arguments")
	require.ErrorContains(t, run(ctx, []string{"-c", cfgPath, "cohort", "drop", "extra"}, &out), "unexpected arguments")
}
