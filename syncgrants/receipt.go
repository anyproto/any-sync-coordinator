package syncgrants

import (
	"context"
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
	networkId  string
	raw        []byte
	validUntil uint64
	retryAfter uint32
	granted    bool
	fresh      atomic.Bool
}

func (c *cachedReceipt) Close() error {
	return nil
}

func (c *cachedReceipt) TryClose(_ time.Duration) (bool, error) {
	return true, nil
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
	obj, err := s.limiterCache.Get(ctx, identity)
	if err != nil {
		return false, err
	}
	return obj.(*accountLimiter).lim.Allow(), nil
}

func (s *syncGrants) getOrLoadReceipt(ctx context.Context, networkKey crypto.PrivKey, accountPubKey crypto.PubKey, identity string) (*coordinatorproto.GetSyncReceiptResponse, error) {
	networkId := networkKey.GetPublic().Network()
	loadCtx := context.WithValue(ctx, receiptLoadKey{}, receiptLoadArgs{
		networkKey: networkKey,
		account:    accountPubKey,
	})

	for range 3 {
		obj, err := s.receiptCache.Get(loadCtx, identity)
		if err != nil {
			return nil, err
		}
		cr := obj.(*cachedReceipt)
		if cr.fresh.CompareAndSwap(true, false) {
			if cr.granted {
				s.receiptsTotal.WithLabelValues(ReceiptStatusGranted).Inc()
			} else {
				s.receiptsTotal.WithLabelValues(ReceiptStatusEmpty).Inc()
			}
			return &coordinatorproto.GetSyncReceiptResponse{
				Receipt:    cr.raw,
				Enforced:   s.conf.Enforced,
				RetryAfter: cr.retryAfter,
			}, nil
		}

		nowTime := s.now()
		if cr.networkId == networkId &&
			nowTime.Before(cr.expiresAt) &&
			uint64(nowTime.Unix()) < cr.validUntil {
			s.receiptsTotal.WithLabelValues(ReceiptStatusCached).Inc()
			return &coordinatorproto.GetSyncReceiptResponse{
				Receipt:    cr.raw,
				Enforced:   s.conf.Enforced,
				RetryAfter: cr.retryAfter,
			}, nil
		}
		_, _ = s.receiptCache.RemoveSame(ctx, identity, cr)
	}
	return nil, coordinatorproto.ErrUnexpected
}

func (s *syncGrants) loadReceipt(ctx context.Context, identity string) (ocache.Object, error) {
	args, ok := ctx.Value(receiptLoadKey{}).(receiptLoadArgs)
	if !ok || args.networkKey == nil {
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
		networkId:  args.networkKey.GetPublic().Network(),
		raw:        raw,
		validUntil: computed.validUntil,
		retryAfter: computed.retryAfter,
		granted:    len(computed.grants) > 0,
	}
	cr.fresh.Store(true)
	return cr, nil
}

func (s *syncGrants) invalidateReceipt(identity string) {
	if s.receiptCache != nil && identity != "" {
		_, _ = s.receiptCache.Remove(context.Background(), identity)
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
