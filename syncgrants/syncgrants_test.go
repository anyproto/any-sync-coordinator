package syncgrants

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/anyproto/any-sync-coordinator/db"
)

type testAppConfig struct {
	mongo      db.Mongo
	syncGrants Config
}

func (c *testAppConfig) Init(_ *app.App) error { return nil }
func (c *testAppConfig) Name() string          { return "config" }
func (c *testAppConfig) GetMongo() db.Mongo    { return c.mongo }
func (c *testAppConfig) GetMetric() metric.Config {
	return metric.Config{}
}
func (c *testAppConfig) GetSyncGrants() Config { return c.syncGrants }

type storeFixture struct {
	SyncGrants
	app    *app.App
	db     db.Database
	metric metric.Metric
}

func newStoreFixture(t *testing.T, cfg Config) *storeFixture {
	t.Helper()
	ctx := context.Background()
	dbName := fmt.Sprintf("coordinator_unittest_grants_%d", time.Now().UnixNano())
	appCfg := &testAppConfig{
		mongo: db.Mongo{
			Connect:  "mongodb://localhost:27017",
			Database: dbName,
		},
		syncGrants: cfg,
	}
	database := db.New()
	m := metric.New()
	sg := New()

	a := new(app.App)
	a.Register(appCfg).Register(database).Register(m).Register(sg)
	require.NoError(t, a.Start(ctx))
	t.Cleanup(func() {
		require.NoError(t, a.Close(ctx))
		require.NoError(t, database.Db().Drop(ctx))
	})
	return &storeFixture{
		SyncGrants: sg,
		app:        a,
		db:         database,
		metric:     m,
	}
}

func newAccountIdentity(t *testing.T) string {
	t.Helper()
	_, pub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	return pub.Account()
}

func allSpacesGrant(validUntil uint64, perms ...authproto.Permission) *authproto.Grant {
	if len(perms) == 0 {
		perms = []authproto.Permission{authproto.Permission_SyncWrite, authproto.Permission_FileWrite}
	}
	return &authproto.Grant{
		Perms:      perms,
		ValidUntil: validUntil,
		Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
	}
}

func spacesGrant(validUntil uint64, spaceIds []string, perms ...authproto.Permission) *authproto.Grant {
	if len(perms) == 0 {
		perms = []authproto.Permission{authproto.Permission_SyncWrite}
	}
	return &authproto.Grant{
		Perms:      perms,
		ValidUntil: validUntil,
		Scope: &authproto.Grant_Spaces{
			Spaces: &authproto.SpaceList{SpaceIds: spaceIds},
		},
	}
}

func readGaugeValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			if matchLabels(m.GetLabel(), labels) {
				return m.GetGauge().GetValue()
			}
		}
	}
	require.FailNowf(t, "metric not found", "gauge %s with labels %v not found", name, labels)
	return 0
}

func matchLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, p := range pairs {
		if v, ok := want[p.GetName()]; !ok || v != p.GetValue() {
			return false
		}
	}
	return true
}

func TestConfigValidationAndMetrics(t *testing.T) {
	t.Run("defaults to open mode and clamped durations", func(t *testing.T) {
		var cfg Config
		require.NoError(t, cfg.Validate())
		assert.Equal(t, ModeOpen, cfg.EffectiveMode())
		assert.Equal(t, "accountGrants", cfg.EffectiveCollName())
		assert.Equal(t, 24*time.Hour, cfg.EffectiveMaxReceiptPeriod())
		assert.Equal(t, 6*time.Hour, cfg.EffectiveEmptyRetryAfter())
		assert.Equal(t, 30*time.Second, cfg.EffectiveReceiptCacheTTL())

		assert.Equal(t, 5*time.Minute, Config{EmptyRetryAfter: time.Minute}.EffectiveEmptyRetryAfter())
		assert.Equal(t, 24*time.Hour, Config{EmptyRetryAfter: 48 * time.Hour}.EffectiveEmptyRetryAfter())
		assert.Equal(t, 2*time.Hour, Config{EmptyRetryAfter: 2 * time.Hour}.EffectiveEmptyRetryAfter())
		assert.Equal(t, time.Minute, Config{ReceiptCacheTTL: 5 * time.Minute}.EffectiveReceiptCacheTTL())
		assert.Equal(t, 2500*time.Millisecond, Config{MaxReceiptPeriod: 10 * time.Second}.EffectiveReceiptCacheTTL())
		assert.Equal(t, 10*time.Second, Config{MaxReceiptPeriod: 40 * time.Second, ReceiptCacheTTL: 45 * time.Second}.EffectiveReceiptCacheTTL())
		assert.Equal(t, time.Second, Config{MaxReceiptPeriod: 2 * time.Second}.EffectiveReceiptCacheTTL())
		assert.Equal(t, 2*time.Minute, Config{}.EffectiveLimiterTTL())
		assert.Equal(t, 5*time.Minute, Config{ReceiptRate: 0.01, ReceiptBurst: 3}.EffectiveLimiterTTL())
		assert.Equal(t, 24*time.Hour, Config{ReceiptRate: 1e-9, ReceiptBurst: 10}.EffectiveLimiterTTL())
	})

	t.Run("invalid configs fail closed", func(t *testing.T) {
		cases := []struct {
			name string
			cfg  Config
		}{
			{
				name: "mode typo",
				cfg:  Config{Mode: "grant"},
			},
			{
				name: "enforced with default open mode",
				cfg:  Config{Enforced: true},
			},
			{
				name: "enforced with explicit open mode",
				cfg:  Config{Mode: ModeOpen, Enforced: true},
			},
			{
				name: "whitespace collName",
				cfg:  Config{CollName: "  "},
			},
			{
				name: "whitespace cohortCollName",
				cfg:  Config{CohortCollName: "\t"},
			},
			{
				name: "collName equals cohortCollName",
				cfg:  Config{CollName: "sameGrantsColl", CohortCollName: "sameGrantsColl"},
			},
			{
				name: "collName equals default cohortCollName",
				cfg:  Config{CollName: "accountGrantsCohort"},
			},
			{
				name: "cohortCollName equals default collName",
				cfg:  Config{CohortCollName: "accountGrants"},
			},
			{
				name: "collName starts with system.",
				cfg:  Config{CollName: "system.grants"},
			},
			{
				name: "cohortCollName starts with system.",
				cfg:  Config{CohortCollName: "SYSTEM.cohort"},
			},
			{
				name: "collName collides with spaces",
				cfg:  Config{CollName: "spaces"},
			},
			{
				name: "cohortCollName collides with deletionLog",
				cfg:  Config{CohortCollName: "deletionLog"},
			},
			{
				name: "collName collides with nodeconf lowercase",
				cfg:  Config{CollName: "nodeconf"},
			},
			{
				name: "cohortCollName collides with settings",
				cfg:  Config{CohortCollName: "settings"},
			},
			{
				name: "negative maxReceiptPeriod",
				cfg:  Config{MaxReceiptPeriod: -time.Second},
			},
			{
				name: "sub-second maxReceiptPeriod",
				cfg:  Config{MaxReceiptPeriod: 500 * time.Millisecond},
			},
			{
				name: "negative emptyRetryAfter",
				cfg:  Config{EmptyRetryAfter: -time.Minute},
			},
			{
				name: "negative receiptCacheTTL",
				cfg:  Config{ReceiptCacheTTL: -time.Second},
			},
			{
				name: "sub-second receiptCacheTTL",
				cfg:  Config{ReceiptCacheTTL: 500 * time.Millisecond},
			},
			{
				name: "negative receiptRate",
				cfg:  Config{ReceiptRate: -0.5},
			},
			{
				name: "NaN receiptRate",
				cfg:  Config{ReceiptRate: math.NaN()},
			},
			{
				name: "+Inf receiptRate",
				cfg:  Config{ReceiptRate: math.Inf(1)},
			},
			{
				name: "-Inf receiptRate",
				cfg:  Config{ReceiptRate: math.Inf(-1)},
			},
			{
				name: "reserved source admin in providers",
				cfg: Config{
					Providers: []ProviderConfig{{PeerIds: []string{"peer1"}, Sources: []string{SourceAdmin}}},
				},
			},
			{
				name: "reserved source transition in providers",
				cfg: Config{
					Providers: []ProviderConfig{{PeerIds: []string{"peer1"}, Sources: []string{SourceTransition}}},
				},
			},
			{
				name: "empty provider peerIds",
				cfg: Config{
					Providers: []ProviderConfig{{Sources: []string{SourcePP}}},
				},
			},
			{
				name: "defaultGrant unknown permission",
				cfg: Config{
					DefaultGrant: &DefaultGrantConfig{
						Perms:       []string{"unknownPerm"},
						AllSpaces:   true,
						ValidPeriod: time.Hour,
					},
				},
			},
			{
				name: "defaultGrant without scope",
				cfg: Config{
					DefaultGrant: &DefaultGrantConfig{
						ValidPeriod: time.Hour,
					},
				},
			},
			{
				name: "defaultGrant without lifetime",
				cfg: Config{
					DefaultGrant: &DefaultGrantConfig{
						AllSpaces: true,
					},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				require.Error(t, tc.cfg.Validate())

				a := new(app.App)
				a.Register(&testAppConfig{
					mongo:      db.Mongo{Connect: "mongodb://localhost:27017", Database: "coordinator_unittest_invalid"},
					syncGrants: tc.cfg,
				}).Register(db.New()).Register(New())
				err := a.Start(context.Background())
				require.Error(t, err)
				_ = a.Close(context.Background())
			})
		}
	})

	t.Run("exports mode and enforced gauges", func(t *testing.T) {
		fxOpen := newStoreFixture(t, Config{})
		assert.Equal(t, 1.0, readGaugeValue(t, fxOpen.metric.Registry(), "coordinator_sync_grants_mode", map[string]string{"mode": "open"}))
		assert.Equal(t, 0.0, readGaugeValue(t, fxOpen.metric.Registry(), "coordinator_sync_grants_mode", map[string]string{"mode": "grants"}))
		assert.Equal(t, 0.0, readGaugeValue(t, fxOpen.metric.Registry(), "coordinator_sync_grants_enforced", nil))

		fxGrants := newStoreFixture(t, Config{Mode: ModeGrants, Enforced: true})
		assert.Equal(t, 0.0, readGaugeValue(t, fxGrants.metric.Registry(), "coordinator_sync_grants_mode", map[string]string{"mode": "open"}))
		assert.Equal(t, 1.0, readGaugeValue(t, fxGrants.metric.Registry(), "coordinator_sync_grants_mode", map[string]string{"mode": "grants"}))
		assert.Equal(t, 1.0, readGaugeValue(t, fxGrants.metric.Registry(), "coordinator_sync_grants_enforced", nil))
	})

	t.Run("strict YAML decoding rejects unknown keys and reserved collisions", func(t *testing.T) {
		for _, reserved := range []string{
			"spaces", "deletionLog", "inboxMessages", "invites", "identities",
			"fileUsage", "nodeConf", "nodeconf", "aclEventLog", "log", "settings",
			"accountLimit", "identityRepo", "childSpacesLock", "inboxLock",
		} {
			require.Error(t, Config{CollName: reserved}.Validate(), "collName=%s", reserved)
			require.Error(t, Config{CohortCollName: reserved}.Validate(), "cohortCollName=%s", reserved)
		}

		var emptyCfg Config
		require.NoError(t, yaml.Unmarshal([]byte("null\n"), &emptyCfg))
		require.NoError(t, emptyCfg.Validate())

		for _, nonFiniteYAML := range []string{
			"receiptRate: .nan\n",
			"receiptRate: .inf\n",
			"receiptRate: -.inf\n",
		} {
			var cfg Config
			require.NoError(t, yaml.Unmarshal([]byte(nonFiniteYAML), &cfg))
			require.Error(t, cfg.Validate(), "yaml:\n%s", nonFiniteYAML)
		}

		oversizedSpaces := make([]string, 110)
		for i := range oversizedSpaces {
			oversizedSpaces[i] = fmt.Sprintf("bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqcsgz7soitae.%012d", i)
		}
		oversizedDefault := Config{
			Mode: ModeGrants,
			DefaultGrant: &DefaultGrantConfig{
				AllSpaces:   false,
				Spaces:      oversizedSpaces,
				ValidPeriod: time.Hour,
			},
		}
		require.ErrorContains(t, oversizedDefault.Validate(), "receipt size exceeds")

		for _, rawYAML := range []string{
			"unknownKey: 1\n",
			"mode: grants\ndefaultGrant:\n  unknownDefaultField: true\n",
			"mode: grants\nproviders:\n  - peerIds: [p1]\n    sources: [pp]\n    extra: bad\n",
			"&loop\n<<: *loop\n",
			"&loop\n<<: [*loop]\n",
		} {
			var cfg Config
			require.Error(t, yaml.Unmarshal([]byte(rawYAML), &cfg), "yaml:\n%s", rawYAML)
		}
	})
}

func TestAuthorizePeer(t *testing.T) {
	id := newAccountIdentity(t)

	t.Run("default nodeconf payment peer writes pp only", func(t *testing.T) {
		fx := newStoreFixture(t, Config{Mode: ModeGrants})
		ppEntry := []*coordinatorproto.AccountGrantsEntry{{
			Identity: id,
			Source:   SourcePP,
			Revision: 1,
		}}
		require.NoError(t, fx.AuthorizePeer("pp.peer", func() bool { return true }, ppEntry))
		require.ErrorIs(t, fx.AuthorizePeer("tree.peer", func() bool { return false }, nil), coordinatorproto.ErrForbidden)
		require.ErrorIs(t, fx.AuthorizePeer("", func() bool { return true }, ppEntry), coordinatorproto.ErrForbidden)

		for _, forbiddenSrc := range []string{SourceAdmin, SourceTransition, "partner"} {
			err := fx.AuthorizePeer("pp.peer", func() bool { return true }, []*coordinatorproto.AccountGrantsEntry{{
				Identity: id,
				Source:   forbiddenSrc,
				Revision: 1,
			}})
			require.ErrorIs(t, err, coordinatorproto.ErrForbidden)
		}

		// Empty source passes AuthorizePeer so Set reports positional GrantsInvalid.
		require.NoError(t, fx.AuthorizePeer("pp.peer", func() bool { return true }, []*coordinatorproto.AccountGrantsEntry{{
			Identity: id,
			Source:   "",
			Revision: 1,
		}}))
	})

	t.Run("explicit providers override default payment peers", func(t *testing.T) {
		fx := newStoreFixture(t, Config{
			Mode: ModeGrants,
			Providers: []ProviderConfig{
				{PeerIds: []string{"partner.peer"}, Sources: []string{"stripe", "apple"}},
			},
		})
		require.ErrorIs(t, fx.AuthorizePeer("pp.peer", func() bool { return true }, nil), coordinatorproto.ErrForbidden)
		require.NoError(t, fx.AuthorizePeer("partner.peer", func() bool { return false }, []*coordinatorproto.AccountGrantsEntry{
			{Identity: id, Source: "stripe", Revision: 1},
			{Identity: id, Source: "apple", Revision: 1},
		}))
		require.ErrorIs(t, fx.AuthorizePeer("partner.peer", func() bool { return false }, []*coordinatorproto.AccountGrantsEntry{
			{Identity: id, Source: "stripe", Revision: 1},
			{Identity: id, Source: SourcePP, Revision: 1},
		}), coordinatorproto.ErrForbidden)
	})
}

func TestSetValidationDuplicatesAndRevisions(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{Mode: ModeGrants})

	alice := newAccountIdentity(t)
	bob := newAccountIdentity(t)
	carol := newAccountIdentity(t)

	t.Run("empty and oversized batches", func(t *testing.T) {
		res, err := fx.Set(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, res)

		oversized := make([]*coordinatorproto.AccountGrantsEntry, MaxBatchEntries+1)
		_, err = fx.Set(ctx, oversized)
		require.ErrorIs(t, err, coordinatorproto.ErrUnexpected)
	})

	t.Run("positional validation lets valid siblings proceed", func(t *testing.T) {
		_, netKey, err := crypto.GenerateRandomEd25519KeyPair()
		require.NoError(t, err)

		entries := []*coordinatorproto.AccountGrantsEntry{
			nil,
			{Identity: "", Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(2000)}},
			{Identity: netKey.Network(), Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(2000)}},
			{Identity: alice, Source: "", Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(2000)}},
			{Identity: alice, Source: SourcePP, Revision: 0, Grants: []*authproto.Grant{allSpacesGrant(2000)}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{nil}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{{ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: true}}}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{{Perms: []authproto.Permission{authproto.Permission_PermUnspecified}, ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: true}}}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{{Perms: []authproto.Permission{authproto.Permission_SyncWrite}, ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: false}}}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{spacesGrant(2000, nil)}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{spacesGrant(2000, []string{"sp1", ""})}},
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{{Perms: []authproto.Permission{authproto.Permission_SyncWrite}, ValidUntil: 2000}}},
			// Valid sibling entry in the same batch:
			{Identity: bob, Source: SourcePP, Revision: 10, Grants: []*authproto.Grant{allSpacesGrant(2000)}},
		}
		// Note: alice appears multiple times above too; test single invalid entries separately below as well.
		res, err := fx.Set(ctx, entries)
		require.NoError(t, err)
		require.Len(t, res, len(entries))
		for i := range len(entries) - 1 {
			assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[i].Status, "index %d", i)
		}
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[len(entries)-1].Status)
		assert.Equal(t, uint64(10), res[len(entries)-1].StoredRevision)

		// Verify single invalid grant checks without duplicate (identity, source).
		singleInvalids := [][]*authproto.Grant{
			{nil},
			{{ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: true}}},
			{{Perms: []authproto.Permission{authproto.Permission_PermUnspecified}, ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: true}}},
			{{Perms: []authproto.Permission{authproto.Permission_SyncWrite}, ValidUntil: 2000, Scope: &authproto.Grant_AllSpaces{AllSpaces: false}}},
			{spacesGrant(2000, nil)},
			{spacesGrant(2000, []string{"sp1", ""})},
			{{Perms: []authproto.Permission{authproto.Permission_SyncWrite}, ValidUntil: 2000}},
		}
		for i, badGrants := range singleInvalids {
			r, setErr := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
				Identity: bob,
				Source:   SourcePP,
				Revision: 11,
				Grants:   badGrants,
			}})
			require.NoError(t, setErr, "case %d", i)
			require.Len(t, r, 1)
			assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, r[0].Status, "case %d", i)
			assert.Equal(t, uint64(10), r[0].StoredRevision, "case %d", i)
		}
	})

	t.Run("repeated identity and source marks all occurrences invalid without applying any", func(t *testing.T) {
		res, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{
			{Identity: bob, Source: SourcePP, Revision: 20, Grants: []*authproto.Grant{allSpacesGrant(3000)}},
			{Identity: carol, Source: SourcePP, Revision: 5, Grants: []*authproto.Grant{spacesGrant(3000, []string{"s2", "s1"})}},
			{Identity: bob, Source: SourcePP, Revision: 21, Grants: []*authproto.Grant{allSpacesGrant(4000)}},
		})
		require.NoError(t, err)
		require.Len(t, res, 3)

		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[0].Status)
		assert.Equal(t, uint64(10), res[0].StoredRevision)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[1].Status)
		assert.Equal(t, uint64(5), res[1].StoredRevision)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[2].Status)
		assert.Equal(t, uint64(10), res[2].StoredRevision)

		// Different sources for the same identity in one batch are allowed.
		res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{
			{Identity: alice, Source: SourcePP, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(3000)}},
			{Identity: alice, Source: SourceAdmin, Revision: 1, Grants: []*authproto.Grant{allSpacesGrant(4000)}},
		})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[1].Status)
	})

	t.Run("revision ordering idempotency conflict and tombstone", func(t *testing.T) {
		// Stale revision on bob (currently at 10).
		res, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 9,
			Grants:   []*authproto.Grant{allSpacesGrant(5000)},
		}})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsStale, res[0].Status)
		assert.Equal(t, uint64(10), res[0].StoredRevision)

		// Same revision (10) with semantically identical grant (reversed perm order).
		res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 10,
			Grants:   []*authproto.Grant{allSpacesGrant(2000, authproto.Permission_FileWrite, authproto.Permission_SyncWrite)},
		}})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)
		assert.Equal(t, uint64(10), res[0].StoredRevision)

		// Same revision (10) with different content -> GrantsConflict.
		res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 10,
			Grants:   []*authproto.Grant{allSpacesGrant(9999)},
		}})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsConflict, res[0].Status)
		assert.Equal(t, uint64(10), res[0].StoredRevision)

		// Tombstone empty grants at revision 15 keeps document and revision 15.
		res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 15,
			Grants:   nil,
		}})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)
		assert.Equal(t, uint64(15), res[0].StoredRevision)

		rows, err := fx.Get(ctx, bob)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Equal(t, uint64(15), rows[0].Revision)
		assert.Empty(t, rows[0].Grants)

		// Replay of revision 12 after tombstone at 15 is rejected as GrantsStale.
		res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: bob,
			Source:   SourcePP,
			Revision: 12,
			Grants:   []*authproto.Grant{allSpacesGrant(9999)},
		}})
		require.NoError(t, err)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsStale, res[0].Status)
		assert.Equal(t, uint64(15), res[0].StoredRevision)
	})

	t.Run("proto vector wire compatibility", func(t *testing.T) {
		rawHex := "0a4b0a30413661666f4468623277316555365465536d694559743744324e45614e634373584843627975637a346953444b695942120270701a0c0a0201021080bec5db06180120fba0f1c2b1340a3b0a30413661666f4468623277316555365465536d694559743744324e45614e634373584843627975637a346953444b695942120561646d696e2007"
		raw, err := hex.DecodeString(rawHex)
		require.NoError(t, err)
		req := &coordinatorproto.AccountGrantsSetRequest{}
		require.NoError(t, req.UnmarshalVT(raw))
		require.Len(t, req.Entries, 2)

		res, err := fx.Set(ctx, req.Entries)
		require.NoError(t, err)
		require.Len(t, res, 2)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)
		assert.Equal(t, uint64(1800000000123), res[0].StoredRevision)
		assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[1].Status)
		assert.Equal(t, uint64(7), res[1].StoredRevision)
	})
}

func TestSetConcurrentRaces(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{Mode: ModeGrants})
	account := newAccountIdentity(t)

	const workers = 32
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		rev := uint64((w % 8) + 1)
		validUntil := uint64(2000 + (w % 2))
		go func(revision, exp uint64) {
			defer wg.Done()
			res, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
				Identity: account,
				Source:   SourcePP,
				Revision: revision,
				Grants:   []*authproto.Grant{allSpacesGrant(exp)},
			}})
			assert.NoError(t, err)
			if assert.Len(t, res, 1) {
				assert.Contains(t, []coordinatorproto.AccountGrantsStatus{
					coordinatorproto.AccountGrantsStatus_GrantsApplied,
					coordinatorproto.AccountGrantsStatus_GrantsStale,
					coordinatorproto.AccountGrantsStatus_GrantsConflict,
				}, res[0].Status)
			}
		}(rev, validUntil)
	}
	wg.Wait()

	rows, err := fx.Get(ctx, account)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, uint64(8), rows[0].Revision)
}

func TestSet_MaxReceiptSizeGuard(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{Mode: ModeGrants})
	alice := newAccountIdentity(t)
	exp := uint64(time.Now().Add(2 * time.Hour).Unix())

	makeSpaces := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range n {
			out[i] = fmt.Sprintf("bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqcsgz7soitae.%s.%08d", prefix, i)
		}
		return out
	}

	// 1. Single entry whose space list exceeds auth.MaxReceiptSize is rejected as GrantsInvalid.
	res, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: alice,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp, makeSpaces("single", 110))},
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[0].Status)

	// 2. First source with 60 spaces fits cleanly.
	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: alice,
		Source:   SourceAdmin,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp, makeSpaces("admin", 60))},
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)

	// 3. Second source adding 60 distinct spaces would push merged receipt > auth.MaxReceiptSize -> rejected as GrantsInvalid.
	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: alice,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp, makeSpaces("pp", 60))},
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[0].Status)

	// 4. Second source with 30 spaces fits together with admin's 60 spaces (90 spaces total <= 106), and tombstoning always succeeds.
	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: alice,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp, makeSpaces("pp", 30))},
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)

	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: alice,
		Source:   SourcePP,
		Revision: 2,
		Grants:   nil,
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)

	// 5. Same 60 space IDs across two sources with different permissions and different future expirations beyond
	// maxReceiptPeriod (48h vs 72h) will split into two 60-space grants later -> rejected uncapped as GrantsInvalid.
	bob := newAccountIdentity(t)
	shared60 := makeSpaces("shared", 60)
	exp48h := uint64(time.Now().Add(48 * time.Hour).Unix())
	exp72h := uint64(time.Now().Add(72 * time.Hour).Unix())

	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: bob,
		Source:   SourceAdmin,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp48h, shared60, authproto.Permission_SyncWrite)},
	}})
	require.NoError(t, err)
	require.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)

	res, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: bob,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{spacesGrant(exp72h, shared60, authproto.Permission_FileWrite)},
	}})
	require.NoError(t, err)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsInvalid, res[0].Status)
}
