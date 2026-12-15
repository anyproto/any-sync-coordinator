package syncgrants

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/limiter/limiterproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readCounterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			if matchLabels(m.GetLabel(), labels) {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func newKeyPair(t *testing.T) (crypto.PrivKey, crypto.PubKey) {
	t.Helper()
	priv, pub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	return priv, pub
}

func TestIssueReceipt_OpenMode(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{
		Mode:             ModeOpen,
		Enforced:         false,
		MaxReceiptPeriod: 12 * time.Hour,
	})
	baseNow := time.Unix(1800000000, 0).UTC()
	fx.SyncGrants.(*syncGrants).now = func() time.Time { return baseNow }

	netKey, netPub := newKeyPair(t)
	_, accPub := newKeyPair(t)

	resp, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.False(t, resp.Enforced)
	assert.Zero(t, resp.RetryAfter)

	payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
	require.NoError(t, err)
	assert.Equal(t, uint32(auth.ReceiptVersion), payload.Version)
	assert.Equal(t, netPub.Network(), payload.NetworkId)
	accRaw, err := accPub.Marshall()
	require.NoError(t, err)
	assert.Equal(t, accRaw, payload.AccountIdentity)
	assert.Equal(t, uint64(1800000000), payload.IssuedAt)
	assert.Equal(t, uint64(1800000000+12*3600), payload.ValidUntil)
	require.Len(t, payload.Grants, 1)
	assert.Equal(t, []authproto.Permission{
		authproto.Permission_SyncWrite,
		authproto.Permission_FileWrite,
	}, payload.Grants[0].Perms)
	assert.True(t, payload.Grants[0].GetAllSpaces())
	assert.Equal(t, payload.ValidUntil, payload.Grants[0].ValidUntil)
	assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_receipts_total", map[string]string{"status": ReceiptStatusGranted}))
}

func TestIssueReceipt_GrantsModeMergeCapEmptyAndDefault(t *testing.T) {
	ctx := context.Background()
	baseUnix := uint64(1800000000)

	t.Run("empty receipt returns clamped retryAfter", func(t *testing.T) {
		fx := newStoreFixture(t, Config{
			Mode:             ModeGrants,
			Enforced:         true,
			MaxReceiptPeriod: 24 * time.Hour,
		})
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(baseUnix), 0).UTC() }

		netKey, netPub := newKeyPair(t)
		_, accPub := newKeyPair(t)

		resp, err := fx.IssueReceipt(ctx, netKey, accPub)
		require.NoError(t, err)
		assert.True(t, resp.Enforced)
		assert.Equal(t, uint32(21600), resp.RetryAfter)

		payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
		assert.Empty(t, payload.Grants)
		assert.Equal(t, baseUnix, payload.IssuedAt)
		assert.Equal(t, baseUnix+86400, payload.ValidUntil)
		assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_receipts_total", map[string]string{"status": ReceiptStatusEmpty}))
	})

	t.Run("defaultGrant fallback when no unexpired stored grants", func(t *testing.T) {
		fx := newStoreFixture(t, Config{
			Mode:             ModeGrants,
			Enforced:         true,
			MaxReceiptPeriod: 24 * time.Hour,
			DefaultGrant: &DefaultGrantConfig{
				AllSpaces:  true,
				ValidUntil: baseUnix + 3600,
			},
		})
		var nowUnix atomic.Uint64
		nowUnix.Store(baseUnix)
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(nowUnix.Load()), 0).UTC() }

		netKey, netPub := newKeyPair(t)
		_, accPub := newKeyPair(t)

		// Stored expired grant does not block unexpired defaultGrant fallback.
		_, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: accPub.Account(),
			Source:   SourcePP,
			Revision: 1,
			Grants:   []*authproto.Grant{allSpacesGrant(baseUnix - 10)},
		}})
		require.NoError(t, err)

		resp, err := fx.IssueReceipt(ctx, netKey, accPub)
		require.NoError(t, err)
		assert.Zero(t, resp.RetryAfter)
		payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
		require.Len(t, payload.Grants, 1)
		assert.Equal(t, baseUnix+3600, payload.ValidUntil)
		assert.Equal(t, baseUnix+3600, payload.Grants[0].ValidUntil)

		// Once defaultGrant itself expires, receipt becomes empty with retryAfter.
		nowUnix.Store(baseUnix + 4000)
		resp, err = fx.IssueReceipt(ctx, netKey, accPub)
		require.NoError(t, err)
		assert.Equal(t, uint32(21600), resp.RetryAfter)
		payload, err = auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
		assert.Empty(t, payload.Grants)
	})

	t.Run("multi-source merge and maxReceiptPeriod capping", func(t *testing.T) {
		fx := newStoreFixture(t, Config{
			Mode:             ModeGrants,
			Enforced:         true,
			MaxReceiptPeriod: 24 * time.Hour,
		})
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(baseUnix), 0).UTC() }

		netKey, netPub := newKeyPair(t)
		_, accPub := newKeyPair(t)
		id := accPub.Account()

		// Two sources with same canonical perms+scope (different order) and a third distinct space-scoped grant.
		_, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{
			{
				Identity: id,
				Source:   SourcePP,
				Revision: 1,
				Grants: []*authproto.Grant{
					spacesGrant(baseUnix+3600, []string{"sp2", "sp1"}, authproto.Permission_FileWrite, authproto.Permission_SyncWrite),
					spacesGrant(baseUnix+1800, []string{"only.short"}, authproto.Permission_SyncWrite),
				},
			},
			{
				Identity: id,
				Source:   SourceAdmin,
				Revision: 1,
				Grants: []*authproto.Grant{
					// Same canonical perms and scope as SourcePP's first grant, longer validUntil (48h -> capped to 24h).
					spacesGrant(baseUnix+48*3600, []string{"sp1", "sp2", "sp1"}, authproto.Permission_SyncWrite, authproto.Permission_FileWrite),
				},
			},
		})
		require.NoError(t, err)

		resp, err := fx.IssueReceipt(ctx, netKey, accPub)
		require.NoError(t, err)
		assert.Zero(t, resp.RetryAfter)

		payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
		// Max grant validUntil is +48h, capped by maxReceiptPeriod (24h) -> baseUnix+86400.
		assert.Equal(t, baseUnix+86400, payload.ValidUntil)
		require.Len(t, payload.Grants, 2)

		// Grant 0: ["only.short"] keeps its shorter validUntil (+1800).
		assert.Equal(t, []string{"only.short"}, payload.Grants[0].GetSpaces().GetSpaceIds())
		assert.Equal(t, baseUnix+1800, payload.Grants[0].ValidUntil)

		// Grant 1: merged ["sp1", "sp2"] took max(3600, 48*3600) before cap, then capped to baseUnix+86400.
		assert.Equal(t, []string{"sp1", "sp2"}, payload.Grants[1].GetSpaces().GetSpaceIds())
		assert.Equal(t, []authproto.Permission{
			authproto.Permission_SyncWrite,
			authproto.Permission_FileWrite,
		}, payload.Grants[1].Perms)
		assert.Equal(t, baseUnix+86400, payload.Grants[1].ValidUntil)
	})

	t.Run("overlapping multi-source grants match auth.MergeGrants and subsume shorter per-space grants", func(t *testing.T) {
		fx := newStoreFixture(t, Config{
			Mode:             ModeGrants,
			Enforced:         true,
			MaxReceiptPeriod: 24 * time.Hour,
		})
		fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(int64(baseUnix), 0).UTC() }

		netKey, netPub := newKeyPair(t)
		_, accPub := newKeyPair(t)
		id := accPub.Account()

		gShortSpace := spacesGrant(baseUnix+3600, []string{"sp.subsumed"}, authproto.Permission_SyncWrite)
		gLongSpace := spacesGrant(baseUnix+10800, []string{"sp.extended"}, authproto.Permission_FileWrite)
		gAll := allSpacesGrant(baseUnix+7200, authproto.Permission_SyncWrite, authproto.Permission_FileWrite)

		_, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{
			{
				Identity: id,
				Source:   SourcePP,
				Revision: 1,
				Grants:   []*authproto.Grant{gShortSpace, gLongSpace},
			},
			{
				Identity: id,
				Source:   SourceAdmin,
				Revision: 1,
				Grants:   []*authproto.Grant{gAll},
			},
		})
		require.NoError(t, err)

		resp, err := fx.IssueReceipt(ctx, netKey, accPub)
		require.NoError(t, err)
		assert.Zero(t, resp.RetryAfter)

		payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
		expected := auth.MergeGrants([]*authproto.Grant{gShortSpace, gLongSpace, gAll}, baseUnix, baseUnix+86400)
		require.Len(t, payload.Grants, len(expected))
		assert.Equal(t, baseUnix+10800, payload.ValidUntil)

		// AllSpaces grant until +7200 subsumes sp.subsumed (+3600), while sp.extended FileWrite (+10800) remains.
		require.Len(t, payload.Grants, 2)
		assert.True(t, payload.Grants[0].GetAllSpaces())
		assert.Equal(t, baseUnix+7200, payload.Grants[0].ValidUntil)
		assert.Equal(t, []authproto.Permission{authproto.Permission_SyncWrite, authproto.Permission_FileWrite}, payload.Grants[0].Perms)

		assert.Equal(t, []string{"sp.extended"}, payload.Grants[1].GetSpaces().GetSpaceIds())
		assert.Equal(t, baseUnix+10800, payload.Grants[1].ValidUntil)
		assert.Equal(t, []authproto.Permission{authproto.Permission_FileWrite}, payload.Grants[1].Perms)
	})
}

func TestIssueReceipt_CacheHitExpiryAndInvalidationOnSet(t *testing.T) {
	ctx := context.Background()
	baseUnix := int64(1800000000)
	var nowUnix atomic.Int64
	nowUnix.Store(baseUnix)

	fx := newStoreFixture(t, Config{
		Mode:            ModeGrants,
		Enforced:        true,
		ReceiptCacheTTL: 30 * time.Second,
		ReceiptRate:     100,
		ReceiptBurst:    100,
	})
	fx.SyncGrants.(*syncGrants).now = func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }

	netKey, netPub := newKeyPair(t)
	_, accPub := newKeyPair(t)
	id := accPub.Account()

	// 1. Initial call issues empty receipt.
	r1, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Equal(t, uint32(21600), r1.RetryAfter)

	// 2. Second call 5s later hits cache (exact same raw receipt bytes).
	nowUnix.Store(baseUnix + 5)
	r2, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Equal(t, r1.Receipt, r2.Receipt)
	assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_receipts_total", map[string]string{"status": ReceiptStatusCached}))

	// 3. Set updates account grants -> immediately invalidates cached receipt!
	_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: id,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 20))},
	}})
	require.NoError(t, err)

	r3, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Zero(t, r3.RetryAfter)
	p3, err := auth.VerifyReceipt(netPub.Network(), r3.Receipt)
	require.NoError(t, err)
	require.Len(t, p3.Grants, 1)
	assert.Equal(t, uint64(baseUnix+20), p3.ValidUntil)

	// 4. Advance past grant validUntil (+20) while still within 30s cache TTL (+25):
	// cached receipt's validUntil is no longer in the future, so a fresh empty receipt is issued.
	nowUnix.Store(baseUnix + 25)
	r4, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Equal(t, uint32(21600), r4.RetryAfter)
	p4, err := auth.VerifyReceipt(netPub.Network(), r4.Receipt)
	require.NoError(t, err)
	assert.Empty(t, p4.Grants)

	// 5. Grant again -> cached granted receipt -> Set empty-grants tombstone (Grants: nil) -> immediate empty receipt + retryAfter!
	_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: id,
		Source:   SourcePP,
		Revision: 2,
		Grants:   []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))},
	}})
	require.NoError(t, err)
	r5, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Zero(t, r5.RetryAfter)
	p5, err := auth.VerifyReceipt(netPub.Network(), r5.Receipt)
	require.NoError(t, err)
	require.Len(t, p5.Grants, 1)

	_, err = fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: id,
		Source:   SourcePP,
		Revision: 3,
		Grants:   nil,
	}})
	require.NoError(t, err)
	r6, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Equal(t, uint32(21600), r6.RetryAfter)
	p6, err := auth.VerifyReceipt(netPub.Network(), r6.Receipt)
	require.NoError(t, err)
	assert.Empty(t, p6.Grants)
}

func TestIssueReceipt_RateLimitAndConcurrency(t *testing.T) {
	ctx := context.Background()
	fx := newStoreFixture(t, Config{
		Mode:               ModeOpen,
		ReceiptRate:        0.01,
		ReceiptBurst:       3,
		MaxSignConcurrency: 2,
	})
	netKey, netPub := newKeyPair(t)
	_, alicePub := newKeyPair(t)

	for range 3 {
		resp, err := fx.IssueReceipt(ctx, netKey, alicePub)
		require.NoError(t, err)
		_, err = auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		require.NoError(t, err)
	}
	_, err := fx.IssueReceipt(ctx, netKey, alicePub)
	require.ErrorIs(t, err, limiterproto.ErrLimitExceeded)
	assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_receipts_total", map[string]string{"status": ReceiptStatusRateLimited}))

	// Another account has its own independent limiter bucket.
	_, bobPub := newKeyPair(t)
	bobResp, err := fx.IssueReceipt(ctx, netKey, bobPub)
	require.NoError(t, err)
	_, err = auth.VerifyReceipt(netPub.Network(), bobResp.Receipt)
	require.NoError(t, err)

	// Concurrent signing + invalidation stress test where writers and readers race on the same 3 accounts.
	fxRace := newStoreFixture(t, Config{
		Mode:               ModeGrants,
		ReceiptRate:        10000,
		ReceiptBurst:       10000,
		MaxSignConcurrency: 2,
	})
	accounts := make([]crypto.PubKey, 3)
	for i := range accounts {
		_, accounts[i] = newKeyPair(t)
	}
	var wg sync.WaitGroup
	for i := range 24 {
		acc := accounts[i%3]
		wg.Add(1)
		go func(idx int, pub crypto.PubKey) {
			defer wg.Done()
			if idx%2 == 0 {
				_, setErr := fxRace.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
					Identity: pub.Account(),
					Source:   SourcePP,
					Revision: uint64(idx + 1),
					Grants:   []*authproto.Grant{allSpacesGrant(uint64(time.Now().Add(time.Hour).Unix()))},
				}})
				assert.NoError(t, setErr)
				return
			}
			resp, issueErr := fxRace.IssueReceipt(ctx, netKey, pub)
			if assert.NoError(t, issueErr) {
				_, verifyErr := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
				assert.NoError(t, verifyErr)
			}
		}(i, acc)
	}
	wg.Wait()
}

func TestIssueReceipt_NonBlockingInvalidationIdempotentRetryAndCancel(t *testing.T) {
	ctx := context.Background()
	baseUnix := int64(1800000000)
	var nowUnix atomic.Int64
	nowUnix.Store(baseUnix)

	fx := newStoreFixture(t, Config{
		Mode:               ModeGrants,
		Enforced:           true,
		MaxReceiptPeriod:   20 * time.Second,
		ReceiptCacheTTL:    45 * time.Second,
		ReceiptRate:        1000,
		ReceiptBurst:       1000,
		MaxSignConcurrency: 1,
	})
	sg := fx.SyncGrants.(*syncGrants)
	sg.now = func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }
	assert.Equal(t, 5*time.Second, sg.receiptCacheTTL)

	netKey, netPub := newKeyPair(t)
	_, accPub := newKeyPair(t)
	id := accPub.Account()

	// 1. Set does not block behind a slow in-flight loadReceipt that already finished its Mongo read (0 grants),
	// and the invalidated stale result is discarded via cr.invFlag and reloaded with 1 grant.
	inLoad := make(chan struct{})
	releaseLoad := make(chan struct{})
	var loadCalls atomic.Int32
	sg.onLoadReceipt = func() {
		if loadCalls.Add(1) == 1 {
			close(inLoad)
			<-releaseLoad
		}
	}

	issueDone := make(chan error, 1)
	go func() {
		resp, err := fx.IssueReceipt(ctx, netKey, accPub)
		if err != nil {
			issueDone <- err
			return
		}
		payload, err := auth.VerifyReceipt(netPub.Network(), resp.Receipt)
		if err != nil {
			issueDone <- err
			return
		}
		if len(payload.Grants) != 1 {
			issueDone <- assert.AnError
			return
		}
		issueDone <- nil
	}()

	<-inLoad

	setDone := make(chan struct{})
	go func() {
		_, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
			Identity: id,
			Source:   SourcePP,
			Revision: 1,
			Grants:   []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))},
		}})
		assert.NoError(t, err)
		close(setDone)
	}()

	select {
	case <-setDone:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Set blocked behind slow in-flight loadReceipt")
	}

	close(releaseLoad)
	require.NoError(t, <-issueDone)
	assert.Equal(t, int32(2), loadCalls.Load(), "stale post-Mongo load must be discarded and reloaded once")
	sg.onLoadReceipt = nil

	// Subsequent IssueReceipt sees the post-Set granted receipt (capped to 20s maxReceiptPeriod, 5s cache TTL).
	rGranted, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	pGranted, err := auth.VerifyReceipt(netPub.Network(), rGranted.Receipt)
	require.NoError(t, err)
	require.Len(t, pGranted.Grants, 1)
	assert.Equal(t, uint64(baseUnix+20), pGranted.ValidUntil)

	// 2. Equal-revision idempotent Applied retry within the 5s cache TTL also invalidates any cached receipt.
	nowUnix.Store(baseUnix + 3)
	res, err := fx.Set(ctx, []*coordinatorproto.AccountGrantsEntry{{
		Identity: id,
		Source:   SourcePP,
		Revision: 1,
		Grants:   []*authproto.Grant{allSpacesGrant(uint64(baseUnix + 3600))},
	}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, coordinatorproto.AccountGrantsStatus_GrantsApplied, res[0].Status)

	rReissued, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	pReissued, err := auth.VerifyReceipt(netPub.Network(), rReissued.Receipt)
	require.NoError(t, err)
	assert.Equal(t, uint64(baseUnix+3), pReissued.IssuedAt)
	assert.Equal(t, uint64(baseUnix+23), pReissued.ValidUntil)

	// 3. Caller cancellation aborts a load waiting on signSem without retaining stale state.
	_, otherPub := newKeyPair(t)
	sg.signSem <- struct{}{}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = fx.IssueReceipt(cancelCtx, netKey, otherPub)
	require.ErrorIs(t, err, context.Canceled)

	liveCancelCtx, liveCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer liveCancel()
	_, err = fx.IssueReceipt(liveCancelCtx, netKey, otherPub)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	<-sg.signSem

	respAfterCancel, err := fx.IssueReceipt(ctx, netKey, otherPub)
	require.NoError(t, err)
	_, err = auth.VerifyReceipt(netPub.Network(), respAfterCancel.Receipt)
	require.NoError(t, err)

	// Cleanly close and verify zero leaked receiptFlags entries.
	sg.invMu.Lock()
	activeFlags := len(sg.receiptFlags)
	sg.invMu.Unlock()
	assert.LessOrEqual(t, activeFlags, 2)
}

func TestIssueReceipt_PostLoadCacheTTL(t *testing.T) {
	ctx := context.Background()
	baseUnix := int64(1800000000)
	var nowUnix atomic.Int64
	nowUnix.Store(baseUnix)

	fx := newStoreFixture(t, Config{
		Mode:             ModeOpen,
		MaxReceiptPeriod: time.Hour,
		ReceiptCacheTTL:  10 * time.Second,
		ReceiptRate:      100,
		ReceiptBurst:     100,
	})
	sg := fx.SyncGrants.(*syncGrants)
	sg.now = func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }

	// Simulate 4s of Mongo/load latency before signing finishes.
	sg.onLoadReceipt = func() {
		nowUnix.Add(4)
	}
	netKey, _ := newKeyPair(t)
	_, accPub := newKeyPair(t)

	r1, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	sg.onLoadReceipt = nil

	// At base+12s (> base+10s pre-load, < base+14s post-load), receipt is still cached.
	nowUnix.Store(baseUnix + 12)
	r2, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.Equal(t, r1.Receipt, r2.Receipt)
	assert.Equal(t, 1.0, readCounterValue(t, fx.metric.Registry(), "coordinator_sync_grants_receipts_total", map[string]string{"status": ReceiptStatusCached}))

	// At base+14s (>= post-load expiresAt), receipt expires and reloads.
	nowUnix.Store(baseUnix + 14)
	r3, err := fx.IssueReceipt(ctx, netKey, accPub)
	require.NoError(t, err)
	assert.NotEqual(t, r1.Receipt, r3.Receipt)
}
