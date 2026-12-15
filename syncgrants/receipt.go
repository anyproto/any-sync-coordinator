package syncgrants

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/limiter/limiterproto"
	"github.com/anyproto/any-sync/util/crypto"
	"go.mongodb.org/mongo-driver/bson"
	"golang.org/x/time/rate"
)

const (
	// ReceiptStatusGranted counts freshly signed receipts containing one or more grants.
	ReceiptStatusGranted = "granted"
	// ReceiptStatusEmpty counts freshly signed receipts containing no grants.
	ReceiptStatusEmpty = "empty"
	// ReceiptStatusCached counts receipt responses served from the per-account cache.
	ReceiptStatusCached = "cached"
	// ReceiptStatusRateLimited counts receipt requests rejected by the per-account rate limiter.
	ReceiptStatusRateLimited = "rate_limited"

	maxReceiptLoadAttempts = 4
)

type receiptLoadKey struct{}

type receiptLoadArgs struct {
	networkKey crypto.PrivKey
	account    crypto.PubKey
}

type computedReceipt struct {
	grants     []*authproto.Grant
	validUntil uint64
	retryAfter uint32
}

type cachedReceipt struct {
	expiresAt  time.Time
	onClose    func()
	invFlag    *atomic.Bool
	networkId  string
	raw        []byte
	closeOnce  sync.Once
	validUntil uint64
	retryAfter uint32
	granted    bool
	fresh      atomic.Bool
}

func (c *cachedReceipt) Close() error {
	c.release()
	return nil
}

func (c *cachedReceipt) TryClose(_ time.Duration) (bool, error) {
	c.release()
	return true, nil
}

func (c *cachedReceipt) release() {
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
}

type accountLimiter struct {
	lim *rate.Limiter
}

func (l *accountLimiter) Close() error {
	return nil
}

func (l *accountLimiter) TryClose(_ time.Duration) (bool, error) {
	return true, nil
}

func (s *syncGrants) IssueReceipt(ctx context.Context, networkKey crypto.PrivKey, accountPubKey crypto.PubKey) (resp *coordinatorproto.GetSyncReceiptResponse, err error) {
	if networkKey == nil {
		return nil, auth.ErrReceiptNetwork
	}
	if accountPubKey == nil {
		return nil, auth.ErrReceiptMalformed
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	identity := accountPubKey.Account()
	allowed, err := s.allowReceiptRequest(ctx, identity)
	if err != nil {
		return nil, err
	}
	if !allowed {
		s.receiptsTotal.WithLabelValues(ReceiptStatusRateLimited).Inc()
		return nil, limiterproto.ErrLimitExceeded
	}
	return s.getOrLoadReceipt(ctx, networkKey, accountPubKey, identity)
}

func (s *syncGrants) allowReceiptRequest(ctx context.Context, identity string) (bool, error) {
	obj, err := s.limiterCache.Get(context.WithoutCancel(ctx), identity)
	if err != nil {
		return false, err
	}
	return obj.(*accountLimiter).lim.Allow(), nil
}

func (s *syncGrants) getOrLoadReceipt(ctx context.Context, networkKey crypto.PrivKey, accountPubKey crypto.PubKey, identity string) (*coordinatorproto.GetSyncReceiptResponse, error) {
	networkId := networkKey.GetPublic().Network()

	slot := new(atomic.Pointer[receiptLoadArgs])
	slot.Store(&receiptLoadArgs{
		networkKey: networkKey,
		account:    accountPubKey,
	})
	defer slot.Store(nil)

	callCtx, cancel := context.WithCancel(context.WithValue(context.Background(), receiptLoadKey{}, slot))
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()

	noCancelCtx := context.WithoutCancel(ctx)
	for attempt := range maxReceiptLoadAttempts {
		obj, err := s.receiptCache.Get(callCtx, identity)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, err
		}
		cr := obj.(*cachedReceipt)
		nowTime := s.now()
		valid := cr.networkId == networkId &&
			nowTime.Before(cr.expiresAt) &&
			uint64(max(0, nowTime.Unix())) < cr.validUntil
		invalidated := cr.invFlag != nil && cr.invFlag.Load()
		if valid && (!invalidated || attempt == maxReceiptLoadAttempts-1) {
			if invalidated {
				_, _ = s.receiptCache.RemoveSame(noCancelCtx, identity, cr)
			}
			if cr.fresh.CompareAndSwap(true, false) {
				if cr.granted {
					s.receiptsTotal.WithLabelValues(ReceiptStatusGranted).Inc()
				} else {
					s.receiptsTotal.WithLabelValues(ReceiptStatusEmpty).Inc()
				}
			} else {
				s.receiptsTotal.WithLabelValues(ReceiptStatusCached).Inc()
			}
			return &coordinatorproto.GetSyncReceiptResponse{
				Receipt:    cr.raw,
				Enforced:   s.conf.Enforced,
				RetryAfter: cr.retryAfter,
			}, nil
		}
		_, _ = s.receiptCache.RemoveSame(noCancelCtx, identity, cr)
	}
	return nil, coordinatorproto.ErrUnexpected
}

func (s *syncGrants) loadReceipt(ctx context.Context, identity string) (ocache.Object, error) {
	slot, _ := ctx.Value(receiptLoadKey{}).(*atomic.Pointer[receiptLoadArgs])
	var args *receiptLoadArgs
	if slot != nil {
		args = slot.Load()
	}
	if args == nil || args.networkKey == nil {
		return nil, auth.ErrReceiptNetwork
	}
	account := args.account
	if account == nil {
		var err error
		account, err = crypto.DecodeAccountAddress(identity)
		if err != nil {
			return nil, err
		}
	}

	invFlag := s.trackReceiptLoad(identity)
	published := false
	defer func() {
		if !published {
			s.untrackReceiptLoad(identity, invFlag)
		}
	}()

	if s.onLoadReceipt != nil {
		s.onLoadReceipt()
	}

	select {
	case s.signSem <- struct{}{}:
		defer func() { <-s.signSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	nowTime := s.now()
	now := uint64(max(0, nowTime.Unix()))
	computed, err := s.computeReceiptGrants(ctx, identity, now)
	if err != nil {
		return nil, err
	}

	raw, err := auth.IssueReceipt(args.networkKey, auth.ReceiptParams{
		Account:    account,
		Grants:     computed.grants,
		IssuedAt:   now,
		ValidUntil: computed.validUntil,
	})
	if err != nil {
		return nil, err
	}

	cr := &cachedReceipt{
		expiresAt:  nowTime.Add(s.receiptCacheTTL),
		onClose:    func() { s.untrackReceiptLoad(identity, invFlag) },
		invFlag:    invFlag,
		networkId:  args.networkKey.GetPublic().Network(),
		raw:        raw,
		validUntil: computed.validUntil,
		retryAfter: computed.retryAfter,
		granted:    len(computed.grants) > 0,
	}
	cr.fresh.Store(true)
	published = true
	return cr, nil
}

func (s *syncGrants) trackReceiptLoad(identity string) *atomic.Bool {
	flag := new(atomic.Bool)
	s.invMu.Lock()
	if s.receiptFlags == nil {
		s.receiptFlags = make(map[string][]*atomic.Bool)
	}
	s.receiptFlags[identity] = append(s.receiptFlags[identity], flag)
	s.invMu.Unlock()
	return flag
}

func (s *syncGrants) untrackReceiptLoad(identity string, flag *atomic.Bool) {
	s.invMu.Lock()
	flags := slices.DeleteFunc(s.receiptFlags[identity], func(f *atomic.Bool) bool {
		return f == flag
	})
	if len(flags) == 0 {
		delete(s.receiptFlags, identity)
	} else {
		s.receiptFlags[identity] = flags
	}
	s.invMu.Unlock()
}

func (s *syncGrants) invalidateReceipt(identity string) {
	if identity == "" {
		return
	}
	s.invMu.Lock()
	for _, flag := range s.receiptFlags[identity] {
		flag.Store(true)
	}
	s.invMu.Unlock()
	if s.receiptCache != nil {
		_, _ = s.receiptCache.TryRemove(identity)
	}
}

func (s *syncGrants) computeReceiptGrants(ctx context.Context, identity string, now uint64) (res computedReceipt, err error) {
	maxPeriodSec := uint64(s.maxReceiptPeriod / time.Second)
	maxReceiptValidUntil := now + maxPeriodSec

	if s.mode == ModeOpen {
		return computedReceipt{
			grants: []*authproto.Grant{{
				Perms: []authproto.Permission{
					authproto.Permission_SyncWrite,
					authproto.Permission_FileWrite,
				},
				ValidUntil: maxReceiptValidUntil,
				Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
			}},
			validUntil: maxReceiptValidUntil,
		}, nil
	}

	merged, err := s.effectiveGrants(ctx, identity, now, maxReceiptValidUntil)
	if err != nil {
		return computedReceipt{}, err
	}
	if len(merged) == 0 {
		return computedReceipt{
			validUntil: maxReceiptValidUntil,
			retryAfter: uint32(s.emptyRetryAfter / time.Second),
		}, nil
	}

	var receiptValidUntil uint64
	for _, g := range merged {
		receiptValidUntil = max(receiptValidUntil, g.ValidUntil)
	}
	return computedReceipt{
		grants:     merged,
		validUntil: receiptValidUntil,
	}, nil
}

func (s *syncGrants) effectiveGrants(ctx context.Context, identity string, now, maxReceiptValidUntil uint64) ([]*authproto.Grant, error) {
	cur, err := s.collection().Find(ctx, bson.D{{Key: "identity", Value: identity}})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	var stored []*authproto.Grant
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return nil, err
		}
		stored = append(stored, doc.toProtoGrants()...)
	}
	if err = cur.Err(); err != nil {
		return nil, err
	}

	merged := auth.MergeGrants(stored, now, maxReceiptValidUntil)
	if len(merged) == 0 && s.conf.DefaultGrant != nil {
		if dg := s.conf.DefaultGrant.ToGrant(now); dg != nil {
			merged = auth.MergeGrants([]*authproto.Grant{dg}, now, maxReceiptValidUntil)
		}
	}
	return merged, nil
}
