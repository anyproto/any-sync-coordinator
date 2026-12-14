package coordinator

import (
	"context"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"go.uber.org/zap"
)

func (r *rpcHandler) AccountGrantsSet(ctx context.Context, req *coordinatorproto.AccountGrantsSetRequest) (resp *coordinatorproto.AccountGrantsSetResponse, err error) {
	st := time.Now()
	defer func() {
		var entries int
		if req != nil {
			entries = len(req.Entries)
		}
		r.c.metric.RequestLog(ctx, "coordinator.accountGrantsSet",
			metric.TotalDur(time.Since(st)),
			zap.Int("entries", entries),
			zap.String("addr", peer.CtxPeerAddr(ctx)),
			zap.Error(err),
		)
	}()
	return r.c.AccountGrantsSet(ctx, req)
}

func (r *rpcHandler) GetSyncReceipt(ctx context.Context, _ *coordinatorproto.GetSyncReceiptRequest) (resp *coordinatorproto.GetSyncReceiptResponse, err error) {
	st := time.Now()
	defer func() {
		r.c.metric.RequestLog(ctx, "coordinator.getSyncReceipt",
			metric.TotalDur(time.Since(st)),
			zap.String("addr", peer.CtxPeerAddr(ctx)),
			zap.Error(err),
		)
	}()
	return nil, coordinatorproto.ErrUnexpected
}
