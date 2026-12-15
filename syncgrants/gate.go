package syncgrants

import (
	"context"
	"slices"
	"time"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"go.mongodb.org/mongo-driver/bson"
	"go.uber.org/zap"
)

const (
	// OpSpaceMakeShareable identifies the SpaceMakeShareable coordinator write gate.
	OpSpaceMakeShareable = "spaceMakeShareable"
	// OpAclAddRecord identifies the AclAddRecord coordinator write gate.
	OpAclAddRecord = "aclAddRecord"
	// OpAclUploadInvite identifies the AclUploadInvite coordinator write gate.
	OpAclUploadInvite = "aclUploadInvite"

	defaultObserveLookupTimeout = 2 * time.Second
)

func (s *syncGrants) CheckWrite(ctx context.Context, identity, spaceId, op string) error {
	if s.mode == ModeOpen {
		return nil
	}
	var allowed bool
	if identity != "" {
		now := uint64(max(0, s.now().Unix()))
		lookupCtx := ctx
		var cancel context.CancelFunc
		if !s.conf.Enforced {
			timeout := s.observeLookupTimeout
			if timeout <= 0 {
				timeout = defaultObserveLookupTimeout
			}
			lookupCtx, cancel = context.WithTimeout(ctx, timeout)
		}
		var err error
		allowed, err = s.hasSyncWriteGrant(lookupCtx, identity, spaceId, now)
		if cancel != nil {
			cancel()
		}
		if err != nil {
			s.checkErrorsTotal.WithLabelValues(op).Inc()
			if !s.conf.Enforced {
				log.Warn("sync grant lookup failed in non-enforced mode; allowing write",
					zap.String("op", op),
					zap.Error(err),
				)
				return nil
			}
			return err
		}
	}
	if allowed {
		return nil
	}
	if !s.conf.Enforced {
		s.wouldDenyTotal.WithLabelValues(op).Inc()
		return nil
	}
	s.deniedTotal.WithLabelValues(op).Inc()
	return auth.ErrGrantRequired
}

func (s *syncGrants) hasSyncWriteGrant(ctx context.Context, identity, spaceId string, now uint64) (bool, error) {
	cur, err := s.collection().Find(ctx, bson.D{{Key: "identity", Value: identity}})
	if err != nil {
		return false, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()

	var hasAnyUnexpired bool
	for cur.Next(ctx) {
		var doc accountGrantsDoc
		if err = cur.Decode(&doc); err != nil {
			return false, err
		}
		for _, g := range doc.Grants {
			if uint64(g.ValidUntil) <= now {
				continue
			}
			hasAnyUnexpired = true
			if !slices.Contains(g.Perms, authproto.Permission_SyncWrite) {
				continue
			}
			if g.AllSpaces || (spaceId != "" && slices.Contains(g.Spaces, spaceId)) {
				return true, nil
			}
		}
	}
	if err = cur.Err(); err != nil {
		return false, err
	}
	if !hasAnyUnexpired && s.conf.DefaultGrant != nil {
		if dg := s.conf.DefaultGrant.ToGrant(now); dg != nil {
			return grantCoversSyncWrite(dg, spaceId), nil
		}
	}
	return false, nil
}

func grantCoversSyncWrite(g *authproto.Grant, spaceId string) bool {
	if g == nil || !slices.Contains(g.Perms, authproto.Permission_SyncWrite) {
		return false
	}
	if g.GetAllSpaces() {
		return true
	}
	if sp := g.GetSpaces(); sp != nil && spaceId != "" {
		return slices.Contains(sp.SpaceIds, spaceId)
	}
	return false
}
