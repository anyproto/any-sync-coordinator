//go:generate mockgen -destination mock_syncgrants/mock_syncgrants.go github.com/anyproto/any-sync-coordinator/syncgrants SyncGrants
package syncgrants

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/prometheus/client_golang/prometheus"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/inbox"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

// CName is the component name of the sync grants store.
const CName = "coordinator.syncgrants"

// MaxBatchEntries caps the number of entries accepted by a single AccountGrantsSet call.
const MaxBatchEntries = 1000

var log = logger.NewNamed(CName)

// StoredGrants represents one stored (identity, source) row in the grant store.
type StoredGrants struct {
	UpdatedAt time.Time
	Identity  string
	Source    string
	Grants    []*authproto.Grant
	Revision  uint64
}

// SyncGrants manages stored account sync grants, source authorization, and sync receipt issuance.
type SyncGrants interface {
	app.ComponentRunnable
	Config() Config
	Mode() string
	AuthorizePeer(peerId string, isPaymentPeer func() bool, entries []*coordinatorproto.AccountGrantsEntry) error
	Set(ctx context.Context, entries []*coordinatorproto.AccountGrantsEntry) (results []*coordinatorproto.AccountGrantsResult, err error)
	Get(ctx context.Context, identity string) (rows []StoredGrants, err error)
	StoredRevision(ctx context.Context, identity, source string) (revision uint64, err error)
	IssueReceipt(ctx context.Context, networkKey crypto.PrivKey, accountPubKey crypto.PubKey) (resp *coordinatorproto.GetSyncReceiptResponse, err error)
	CheckWrite(ctx context.Context, identity, spaceId, op string) error
	CohortSnapshot(ctx context.Context) (res CohortSnapshotResult, err error)
	CohortGrant(ctx context.Context, validUntil uint64, force bool) (applied int, err error)
	CohortApply(ctx context.Context, validUntil uint64, force bool) (applied int, err error)
	CohortReconcile(ctx context.Context) (res CohortReconcileResult, err error)
	CohortDrop(ctx context.Context) error
}

// New creates a new SyncGrants component.
func New() SyncGrants {
	return &syncGrants{
		now: time.Now,
	}
}

type configProvider interface {
	GetSyncGrants() Config
}

type inboxConfigProvider interface {
	GetInbox() inbox.Config
}

type syncGrants struct {
	enforcedGauge        prometheus.Gauge
	metric               metric.Metric
	receiptCache         ocache.OCache
	limiterCache         ocache.OCache
	db                   db.Database
	providerSources      map[string][]string
	receiptFlags         map[string][]*atomic.Bool
	modeGauge            *prometheus.GaugeVec
	cohortColl           *mongo.Collection
	receiptsTotal        *prometheus.CounterVec
	wouldDenyTotal       *prometheus.CounterVec
	deniedTotal          *prometheus.CounterVec
	checkErrorsTotal     *prometheus.CounterVec
	coll                 *mongo.Collection
	signSem              chan struct{}
	spacesColl           *mongo.Collection
	now                  func() time.Time
	onLoadReceipt        func()
	onCohortOp           func(op string)
	onApplyCohortChunk   func()
	collName             string
	cohortCollName       string
	spacesCollName       string
	mode                 string
	conf                 Config
	invMu                sync.Mutex
	maxReceiptPeriod     time.Duration
	emptyRetryAfter      time.Duration
	receiptCacheTTL      time.Duration
	observeLookupTimeout time.Duration
	receiptRate          rate.Limit
	receiptBurst         int
}

func (s *syncGrants) Name() string {
	return CName
}

func (s *syncGrants) Init(a *app.App) error {
	s.db = a.MustComponent(db.CName).(db.Database)
	cfgComp := a.MustComponent("config")
	s.conf = cfgComp.(configProvider).GetSyncGrants()
	if err := s.conf.Validate(); err != nil {
		return err
	}
	if inboxCfg, ok := cfgComp.(inboxConfigProvider); ok {
		if inboxColl := inboxCfg.GetInbox().CollName; inboxColl != "" {
			if inboxColl == s.conf.EffectiveCollName() {
				return fmt.Errorf("invalid syncGrants.collName %q: collides with inbox.collName", inboxColl)
			}
			if inboxColl == s.conf.EffectiveCohortCollName() {
				return fmt.Errorf("invalid syncGrants.cohortCollName %q: collides with inbox.collName", inboxColl)
			}
		}
	}
	if comp := a.Component(metric.CName); comp != nil {
		s.metric = comp.(metric.Metric)
	}
	s.collName = s.conf.EffectiveCollName()
	s.cohortCollName = s.conf.EffectiveCohortCollName()
	s.spacesCollName = spacestatus.DefaultSpacesCollName
	if ss, err := app.GetComponent[spacestatus.SpaceStatus](a); err == nil && ss != nil {
		ss.RegisterSpaceRemoveHook(s.removeSpaceTx)
	}
	s.mode = s.conf.EffectiveMode()
	s.maxReceiptPeriod = s.conf.EffectiveMaxReceiptPeriod()
	s.emptyRetryAfter = s.conf.EffectiveEmptyRetryAfter()
	s.receiptCacheTTL = s.conf.EffectiveReceiptCacheTTL()
	s.observeLookupTimeout = defaultObserveLookupTimeout
	s.receiptRate = rate.Limit(s.conf.EffectiveReceiptRate())
	s.receiptBurst = s.conf.EffectiveReceiptBurst()
	s.signSem = make(chan struct{}, s.conf.EffectiveMaxSignConcurrency())
	s.receiptFlags = make(map[string][]*atomic.Bool)

	gcPeriod := max(time.Second, s.receiptCacheTTL/2)
	s.receiptCache = ocache.New(
		s.loadReceipt,
		ocache.WithTTL(s.receiptCacheTTL),
		ocache.WithGCPeriod(gcPeriod),
	)
	limiterTTL := s.conf.EffectiveLimiterTTL()
	s.limiterCache = ocache.New(
		func(_ context.Context, _ string) (ocache.Object, error) {
			return &accountLimiter{
				lim: rate.NewLimiter(s.receiptRate, s.receiptBurst),
			}, nil
		},
		ocache.WithTTL(limiterTTL),
		ocache.WithGCPeriod(30*time.Second),
	)

	if s.db.Db() != nil {
		s.coll = s.db.Db().Collection(s.collName)
		s.cohortColl = s.db.Db().Collection(s.cohortCollName)
		s.spacesColl = s.db.Db().Collection(s.spacesCollName)
	}
	if len(s.conf.Providers) > 0 {
		s.providerSources = make(map[string][]string)
		for _, p := range s.conf.Providers {
			for _, peerId := range p.PeerIds {
				merged := slices.Concat(s.providerSources[peerId], p.Sources)
				slices.Sort(merged)
				s.providerSources[peerId] = slices.Compact(merged)
			}
		}
	}

	s.modeGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "mode",
		Help:      "Effective sync grants mode (1 for active mode, 0 otherwise).",
	}, []string{"mode"})
	s.enforcedGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "enforced",
		Help:      "Whether sync grants enforcement is enabled (1 when enforced, 0 otherwise).",
	})
	s.receiptsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "receipts_total",
		Help:      "Sync receipt requests processed by status.",
	}, []string{"status"})
	s.wouldDenyTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "would_deny_total",
		Help:      "Coordinator write operations without a covering SyncWrite grant allowed in non-enforced mode.",
	}, []string{"op"})
	s.deniedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "denied_total",
		Help:      "Coordinator write operations rejected for lacking a covering SyncWrite grant.",
	}, []string{"op"})
	s.checkErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "coordinator",
		Subsystem: "sync_grants",
		Name:      "check_errors_total",
		Help:      "Coordinator write grant lookup errors by operation.",
	}, []string{"op"})
	s.modeGauge.WithLabelValues(ModeOpen).Set(boolGauge(s.mode == ModeOpen))
	s.modeGauge.WithLabelValues(ModeGrants).Set(boolGauge(s.mode == ModeGrants))
	s.enforcedGauge.Set(boolGauge(s.conf.Enforced))

	log.Info("sync grants initialized",
		zap.String("mode", s.mode),
		zap.Bool("enforced", s.conf.Enforced),
		zap.Duration("maxReceiptPeriod", s.conf.EffectiveMaxReceiptPeriod()),
		zap.Int("providers", len(s.conf.Providers)),
	)
	return nil
}

func (s *syncGrants) Run(ctx context.Context) error {
	coll := s.collection()
	_ = coll.Database().CreateCollection(ctx, s.collName)
	_, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{
			{Key: "identity", Value: 1},
			{Key: "source", Value: 1},
		},
		Options: options.Index().SetUnique(true),
	})
	if err != nil {
		return err
	}
	if s.metric != nil {
		if registry := s.metric.Registry(); registry != nil {
			registry.MustRegister(
				s.modeGauge,
				s.enforcedGauge,
				s.receiptsTotal,
				s.wouldDenyTotal,
				s.deniedTotal,
				s.checkErrorsTotal,
			)
		}
	}
	return nil
}

func (s *syncGrants) Close(_ context.Context) error {
	var err error
	if s.receiptCache != nil {
		if closeErr := s.receiptCache.Close(); closeErr != nil && !errors.Is(closeErr, ocache.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	if s.limiterCache != nil {
		if closeErr := s.limiterCache.Close(); closeErr != nil && !errors.Is(closeErr, ocache.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}

func (s *syncGrants) Config() Config {
	return s.conf
}

func (s *syncGrants) Mode() string {
	return s.mode
}

func (s *syncGrants) AuthorizePeer(peerId string, isPaymentPeer func() bool, entries []*coordinatorproto.AccountGrantsEntry) error {
	if peerId == "" {
		return coordinatorproto.ErrForbidden
	}
	var allowed []string
	if len(s.conf.Providers) == 0 {
		if isPaymentPeer != nil && isPaymentPeer() {
			allowed = []string{SourcePP}
		}
	} else {
		allowed = s.providerSources[peerId]
	}
	if len(allowed) == 0 {
		return coordinatorproto.ErrForbidden
	}
	if len(entries) > MaxBatchEntries {
		return fmt.Errorf("entries count %d exceeds %d: %w", len(entries), MaxBatchEntries, coordinatorproto.ErrUnexpected)
	}
	for _, entry := range entries {
		if entry == nil || entry.Source == "" {
			continue
		}
		if IsReservedSource(entry.Source) || !slices.Contains(allowed, entry.Source) {
			return coordinatorproto.ErrForbidden
		}
	}
	return nil
}

func (s *syncGrants) Set(ctx context.Context, entries []*coordinatorproto.AccountGrantsEntry) (results []*coordinatorproto.AccountGrantsResult, err error) {
	if len(entries) > MaxBatchEntries {
		return nil, fmt.Errorf("entries count %d exceeds %d: %w", len(entries), MaxBatchEntries, coordinatorproto.ErrUnexpected)
	}
	results = make([]*coordinatorproto.AccountGrantsResult, len(entries))
	if len(entries) == 0 {
		return results, nil
	}

	counts := make(map[entryKey]int, len(entries))
	for _, e := range entries {
		if e != nil && e.Identity != "" && e.Source != "" {
			counts[entryKey{identity: e.Identity, source: e.Source}]++
		}
	}

	now := s.now().UTC()
	for i, e := range entries {
		if e == nil || e.Source == "" {
			results[i] = &coordinatorproto.AccountGrantsResult{
				Status: coordinatorproto.AccountGrantsStatus_GrantsInvalid,
			}
			continue
		}
		accountBytes, validIdentity := decodeAccountBytes(e.Identity)
		if !validIdentity {
			results[i] = &coordinatorproto.AccountGrantsResult{
				Status: coordinatorproto.AccountGrantsStatus_GrantsInvalid,
			}
			continue
		}
		key := entryKey{identity: e.Identity, source: e.Source}
		if counts[key] > 1 || e.Revision == 0 || !validateGrants(e.Grants) || !entryFitsReceiptSize(accountBytes, e.Grants) {
			storedRev, revErr := s.StoredRevision(ctx, e.Identity, e.Source)
			if revErr != nil {
				return nil, revErr
			}
			results[i] = &coordinatorproto.AccountGrantsResult{
				Status:         coordinatorproto.AccountGrantsStatus_GrantsInvalid,
				StoredRevision: storedRev,
			}
			continue
		}
		res, applyErr := s.applyEntry(ctx, e, accountBytes, now)
		if applyErr != nil {
			return nil, applyErr
		}
		results[i] = res
	}
	return results, nil
}

func (s *syncGrants) Get(ctx context.Context, identity string) (rows []StoredGrants, err error) {
	cur, err := s.collection().Find(
		ctx,
		bson.D{{Key: "identity", Value: identity}},
		options.Find().SetSort(bson.D{{Key: "source", Value: 1}}),
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return nil, err
		}
		rows = append(rows, doc.toStoredGrants())
	}
	return rows, cur.Err()
}

func (s *syncGrants) StoredRevision(ctx context.Context, identity, source string) (revision uint64, err error) {
	var doc accountGrantsDoc
	err = s.collection().FindOne(
		ctx,
		bson.D{
			{Key: "identity", Value: identity},
			{Key: "source", Value: source},
		},
		options.FindOne().SetProjection(bson.D{{Key: "revision", Value: 1}}),
	).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return uint64(doc.Revision), nil
}

func (s *syncGrants) collection() *mongo.Collection {
	if s.coll == nil {
		s.coll = s.db.Db().Collection(s.collName)
	}
	return s.coll
}

func (s *syncGrants) loadAccountState(ctx context.Context, identity, source string) (state applyAccountState, err error) {
	cur, err := s.collection().Find(ctx, bson.D{{Key: "identity", Value: identity}})
	if err != nil {
		return applyAccountState{}, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return applyAccountState{}, err
		}
		if doc.Source == source {
			state.stored = doc
			state.hasStored = true
			continue
		}
		state.otherGrants = append(state.otherGrants, doc.toProtoGrants()...)
	}
	if err = cur.Err(); err != nil {
		return applyAccountState{}, err
	}
	return state, nil
}

func (s *syncGrants) mergedGrantsFitReceipt(accountBytes []byte, otherGrants, entryGrants []*authproto.Grant, now time.Time) bool {
	if len(entryGrants) == 0 || len(otherGrants) == 0 {
		return true
	}
	nowUnix := uint64(max(0, now.Unix()))
	combined := slices.Concat(otherGrants, entryGrants)
	merged := auth.MergeGrants(combined, nowUnix, math.MaxUint64)
	if len(merged) == 0 {
		return true
	}
	var receiptValidUntil uint64
	for _, g := range merged {
		receiptValidUntil = max(receiptValidUntil, g.ValidUntil)
	}
	return grantsFitMaxReceiptSize(accountBytes, merged, receiptValidUntil)
}

func (s *syncGrants) applyEntry(ctx context.Context, entry *coordinatorproto.AccountGrantsEntry, accountBytes []byte, now time.Time) (res *coordinatorproto.AccountGrantsResult, err error) {
	coll := s.collection()
	doc := newAccountGrantsDoc(entry, now)

	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		state, loadErr := s.loadAccountState(ctx, entry.Identity, entry.Source)
		if loadErr != nil {
			return nil, loadErr
		}
		if !state.hasStored {
			if !s.mergedGrantsFitReceipt(accountBytes, state.otherGrants, entry.Grants, now) {
				return &coordinatorproto.AccountGrantsResult{
					Status: coordinatorproto.AccountGrantsStatus_GrantsInvalid,
				}, nil
			}
			_, insErr := coll.InsertOne(ctx, doc)
			if insErr == nil {
				db.OnCommit(ctx, func() {
					s.invalidateReceipt(entry.Identity)
				})
				return &coordinatorproto.AccountGrantsResult{
					Status:         coordinatorproto.AccountGrantsStatus_GrantsApplied,
					StoredRevision: entry.Revision,
				}, nil
			}
			if db.IsTransientTransactionError(insErr) {
				return nil, insErr
			}
			if mongo.IsDuplicateKeyError(insErr) {
				continue
			}
			return nil, insErr
		}

		storedRev := uint64(state.stored.Revision)
		if storedRev > entry.Revision {
			return &coordinatorproto.AccountGrantsResult{
				Status:         coordinatorproto.AccountGrantsStatus_GrantsStale,
				StoredRevision: storedRev,
			}, nil
		}
		if storedRev == entry.Revision {
			status := coordinatorproto.AccountGrantsStatus_GrantsConflict
			if grantsEqual(state.stored.toProtoGrants(), entry.Grants) {
				status = coordinatorproto.AccountGrantsStatus_GrantsApplied
				db.OnCommit(ctx, func() {
					s.invalidateReceipt(entry.Identity)
				})
			}
			return &coordinatorproto.AccountGrantsResult{
				Status:         status,
				StoredRevision: storedRev,
			}, nil
		}
		if !s.mergedGrantsFitReceipt(accountBytes, state.otherGrants, entry.Grants, now) {
			return &coordinatorproto.AccountGrantsResult{
				Status:         coordinatorproto.AccountGrantsStatus_GrantsInvalid,
				StoredRevision: storedRev,
			}, nil
		}

		updRes, updErr := coll.UpdateOne(ctx, bson.D{
			{Key: "identity", Value: entry.Identity},
			{Key: "source", Value: entry.Source},
			{Key: "revision", Value: state.stored.Revision},
		}, bson.D{{Key: "$set", Value: bson.D{
			{Key: "grants", Value: doc.Grants},
			{Key: "revision", Value: doc.Revision},
			{Key: "updatedAt", Value: doc.UpdatedAt},
		}}})
		if updErr != nil {
			return nil, updErr
		}
		if updRes.MatchedCount == 1 {
			db.OnCommit(ctx, func() {
				s.invalidateReceipt(entry.Identity)
			})
			return &coordinatorproto.AccountGrantsResult{
				Status:         coordinatorproto.AccountGrantsStatus_GrantsApplied,
				StoredRevision: entry.Revision,
			}, nil
		}
	}
}

type accountGrantsDoc struct {
	UpdatedAt time.Time  `bson:"updatedAt"`
	Identity  string     `bson:"identity"`
	Source    string     `bson:"source"`
	Grants    []grantDoc `bson:"grants"`
	Revision  int64      `bson:"revision"`
}

func (d accountGrantsDoc) toStoredGrants() StoredGrants {
	return StoredGrants{
		Identity:  d.Identity,
		Source:    d.Source,
		Grants:    d.toProtoGrants(),
		Revision:  uint64(d.Revision),
		UpdatedAt: d.UpdatedAt,
	}
}

func (d accountGrantsDoc) toProtoGrants() []*authproto.Grant {
	if len(d.Grants) == 0 {
		return nil
	}
	out := make([]*authproto.Grant, len(d.Grants))
	for i, g := range d.Grants {
		out[i] = g.toProtoGrant()
	}
	return out
}

type grantDoc struct {
	Perms      []authproto.Permission `bson:"perms"`
	Spaces     []string               `bson:"spaces,omitempty"`
	ValidUntil int64                  `bson:"validUntil"`
	AllSpaces  bool                   `bson:"allSpaces,omitempty"`
}

func (g grantDoc) toProtoGrant() *authproto.Grant {
	out := &authproto.Grant{
		Perms:      slices.Clone(g.Perms),
		ValidUntil: uint64(g.ValidUntil),
	}
	if g.AllSpaces {
		out.Scope = &authproto.Grant_AllSpaces{AllSpaces: true}
	} else {
		out.Scope = &authproto.Grant_Spaces{
			Spaces: &authproto.SpaceList{SpaceIds: slices.Clone(g.Spaces)},
		}
	}
	return out
}

type applyAccountState struct {
	otherGrants []*authproto.Grant
	stored      accountGrantsDoc
	hasStored   bool
}

type entryKey struct {
	identity string
	source   string
}

type canonicalGrant struct {
	perms      []authproto.Permission
	spaces     []string
	validUntil uint64
	allSpaces  bool
}

func newAccountGrantsDoc(entry *coordinatorproto.AccountGrantsEntry, now time.Time) accountGrantsDoc {
	grants := make([]grantDoc, len(entry.Grants))
	for i, g := range entry.Grants {
		grants[i] = newGrantDoc(g)
	}
	return accountGrantsDoc{
		Identity:  entry.Identity,
		Source:    entry.Source,
		Grants:    grants,
		Revision:  int64(entry.Revision),
		UpdatedAt: now,
	}
}

func newGrantDoc(g *authproto.Grant) grantDoc {
	perms := slices.Clone(g.Perms)
	slices.Sort(perms)
	perms = slices.Compact(perms)

	doc := grantDoc{
		Perms:      perms,
		ValidUntil: int64(g.ValidUntil),
	}
	switch scope := g.Scope.(type) {
	case *authproto.Grant_AllSpaces:
		doc.AllSpaces = scope.AllSpaces
	case *authproto.Grant_Spaces:
		spaces := slices.Clone(scope.Spaces.SpaceIds)
		slices.Sort(spaces)
		doc.Spaces = slices.Compact(spaces)
	}
	return doc
}

// IsValidAccountIdentity reports whether identity is a canonically encoded Anytype account address.
func IsValidAccountIdentity(identity string) bool {
	_, ok := decodeAccountBytes(identity)
	return ok
}

func decodeAccountBytes(identity string) ([]byte, bool) {
	if identity == "" {
		return nil, false
	}
	pk, err := crypto.DecodeAccountAddress(identity)
	if err != nil || pk == nil || pk.Account() != identity {
		return nil, false
	}
	raw, err := pk.Marshall()
	if err != nil || len(raw) == 0 {
		return nil, false
	}
	return raw, true
}

func entryFitsReceiptSize(accountBytes []byte, grants []*authproto.Grant) bool {
	if len(grants) == 0 {
		return true
	}
	normalized := make([]*authproto.Grant, len(grants))
	for i, g := range grants {
		normalized[i] = &authproto.Grant{
			Perms:      g.Perms,
			ValidUntil: max(g.ValidUntil, 1),
			Scope:      g.Scope,
		}
	}
	merged := auth.MergeGrants(normalized, 0, math.MaxUint64)
	var maxValidUntil uint64
	for _, g := range merged {
		maxValidUntil = max(maxValidUntil, g.ValidUntil)
	}
	return grantsFitMaxReceiptSize(accountBytes, merged, maxValidUntil)
}

func validateGrants(grants []*authproto.Grant) bool {
	for _, g := range grants {
		if !validateGrant(g) {
			return false
		}
	}
	return true
}

func validateGrant(g *authproto.Grant) bool {
	if g == nil || len(g.Perms) == 0 {
		return false
	}
	if slices.ContainsFunc(g.Perms, func(p authproto.Permission) bool {
		return p <= authproto.Permission_PermUnspecified
	}) {
		return false
	}
	switch scope := g.Scope.(type) {
	case *authproto.Grant_AllSpaces:
		return scope != nil && scope.AllSpaces
	case *authproto.Grant_Spaces:
		return scope != nil && scope.Spaces != nil &&
			len(scope.Spaces.SpaceIds) > 0 &&
			!slices.Contains(scope.Spaces.SpaceIds, "")
	default:
		return false
	}
}

func grantsEqual(a, b []*authproto.Grant) bool {
	ca := canonicalizeGrants(a)
	cb := canonicalizeGrants(b)
	return slices.EqualFunc(ca, cb, func(x, y canonicalGrant) bool {
		return x.allSpaces == y.allSpaces &&
			x.validUntil == y.validUntil &&
			slices.Equal(x.perms, y.perms) &&
			slices.Equal(x.spaces, y.spaces)
	})
}

func canonicalizeGrants(grants []*authproto.Grant) []canonicalGrant {
	if len(grants) == 0 {
		return nil
	}
	out := make([]canonicalGrant, 0, len(grants))
	for _, g := range grants {
		if g == nil {
			continue
		}
		perms := slices.Clone(g.Perms)
		slices.Sort(perms)
		perms = slices.Compact(perms)

		cg := canonicalGrant{
			perms:      perms,
			validUntil: g.ValidUntil,
		}
		switch scope := g.Scope.(type) {
		case *authproto.Grant_AllSpaces:
			cg.allSpaces = scope.AllSpaces
		case *authproto.Grant_Spaces:
			if scope.Spaces != nil {
				spaces := slices.Clone(scope.Spaces.SpaceIds)
				slices.Sort(spaces)
				cg.spaces = slices.Compact(spaces)
			}
		}
		out = append(out, cg)
	}
	slices.SortFunc(out, compareCanonicalGrants)
	return slices.CompactFunc(out, func(x, y canonicalGrant) bool {
		return compareCanonicalGrants(x, y) == 0
	})
}

func compareCanonicalGrants(a, b canonicalGrant) int {
	if a.allSpaces != b.allSpaces {
		if a.allSpaces {
			return -1
		}
		return 1
	}
	if c := slices.Compare(a.spaces, b.spaces); c != 0 {
		return c
	}
	if c := slices.Compare(a.perms, b.perms); c != 0 {
		return c
	}
	return cmp.Compare(a.validUntil, b.validUntil)
}

func boolGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}
