package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-coordinator/spacestatus"
	"github.com/anyproto/any-sync-coordinator/syncgrants"
)

func TestNewFromFile(t *testing.T) {
	t.Run("loads sample coordinator config with legacy top-level keys", func(t *testing.T) {
		cfg, err := NewFromFile(filepath.Join("..", "etc", "any-sync-coordinator.yml"))
		require.NoError(t, err)
		assert.Equal(t, syncgrants.ModeOpen, cfg.SyncGrants.EffectiveMode())
		assert.False(t, cfg.SyncGrants.Enforced)
	})

	t.Run("ignores legacy spaceStatus.collName key and keeps spaces collection fixed", func(t *testing.T) {
		raw := "spaceStatus:\n  collName: legacyUnusedSpacesColl\n  runSeconds: 15\n  deletionPeriodDays: 3\n"
		path := filepath.Join(t.TempDir(), "legacy_spacestatus.yml")
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))

		cfg, err := NewFromFile(path)
		require.NoError(t, err)
		assert.Equal(t, 15, cfg.SpaceStatus.RunSeconds)
		assert.Equal(t, "spaces", spacestatus.DefaultSpacesCollName)
	})

	t.Run("loads valid syncGrants config", func(t *testing.T) {
		raw := `
mongo:
  connect: mongodb://localhost:27017
  database: coordinator_test
syncGrants:
  mode: grants
  enforced: true
  collName: customGrants
  cohortCollName: customGrantsCohort
  maxReceiptPeriod: 12h
  defaultGrant:
    perms: [syncWrite, fileWrite]
    allSpaces: true
    validPeriod: 1h
  providers:
    - peerIds: [peer.1]
      sources: [pp]
`
		path := filepath.Join(t.TempDir(), "valid.yml")
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))

		cfg, err := NewFromFile(path)
		require.NoError(t, err)
		assert.Equal(t, syncgrants.ModeGrants, cfg.SyncGrants.EffectiveMode())
		assert.True(t, cfg.SyncGrants.Enforced)
		assert.Equal(t, "customGrants", cfg.SyncGrants.EffectiveCollName())
		assert.Equal(t, "customGrantsCohort", cfg.SyncGrants.EffectiveCohortCollName())
		assert.Equal(t, 12*time.Hour, cfg.SyncGrants.EffectiveMaxReceiptPeriod())
	})

	t.Run("supports YAML anchors and aliases defined outside syncGrants while still rejecting unknown fields", func(t *testing.T) {
		withAnchors := `
sharedPerms: &sharedPerms
  - syncWrite
  - fileWrite
sharedGrantsBase: &sharedGrantsBase
  mode: grants
  enforced: true
syncGrants:
  <<: *sharedGrantsBase
  defaultGrant:
    perms: *sharedPerms
    allSpaces: true
    validPeriod: 2h
`
		path := filepath.Join(t.TempDir(), "anchors.yml")
		require.NoError(t, os.WriteFile(path, []byte(withAnchors), 0o600))

		cfg, err := NewFromFile(path)
		require.NoError(t, err)
		assert.Equal(t, syncgrants.ModeGrants, cfg.SyncGrants.EffectiveMode())
		assert.True(t, cfg.SyncGrants.Enforced)
		require.NotNil(t, cfg.SyncGrants.DefaultGrant)
		assert.Equal(t, []string{"syncWrite", "fileWrite"}, cfg.SyncGrants.DefaultGrant.Perms)

		badMergedAnchor := `
badBase: &badBase
  mode: grants
  typoKeyInAnchor: true
syncGrants:
  <<: *badBase
`
		badPath := filepath.Join(t.TempDir(), "bad_anchors.yml")
		require.NoError(t, os.WriteFile(badPath, []byte(badMergedAnchor), 0o600))
		_, err = NewFromFile(badPath)
		require.ErrorContains(t, err, "typoKeyInAnchor")
	})

	t.Run("rejects unknown keys and invalid combinations under syncGrants", func(t *testing.T) {
		cases := []struct {
			name string
			yaml string
		}{
			{
				name: "misspelled mode key under syncGrants",
				yaml: "syncGrants:\n  mod: grants\n",
			},
			{
				name: "misspelled enforced key under syncGrants",
				yaml: "syncGrants:\n  mode: grants\n  enforce: true\n",
			},
			{
				name: "misspelled key under defaultGrant",
				yaml: "syncGrants:\n  mode: grants\n  defaultGrant:\n    allSpace: true\n    validPeriod: 1h\n",
			},
			{
				name: "misspelled key under providers",
				yaml: "syncGrants:\n  mode: grants\n  providers:\n    - peerId: [peer.1]\n      sources: [pp]\n",
			},
			{
				name: "enforced without grants mode",
				yaml: "syncGrants:\n  enforced: true\n",
			},
			{
				name: "enforced with open mode",
				yaml: "syncGrants:\n  mode: open\n  enforced: true\n",
			},
			{
				name: "collName colliding with custom inbox.collName",
				yaml: "inbox:\n  collName: customInbox\nsyncGrants:\n  mode: grants\n  collName: customInbox\n",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "bad.yml")
				require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o600))
				_, err := NewFromFile(path)
				require.Error(t, err)
			})
		}
	})
}
