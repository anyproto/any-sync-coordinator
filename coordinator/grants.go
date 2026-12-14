package coordinator

import (
	"context"
	"slices"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/nodeconf"
)

// AccountGrantsSet authorizes the calling provider peer and applies a batch of grant updates.
func (c *coordinator) AccountGrantsSet(ctx context.Context, req *coordinatorproto.AccountGrantsSetRequest) (resp *coordinatorproto.AccountGrantsSetResponse, err error) {
	if req == nil {
		return nil, coordinatorproto.ErrUnexpected
	}
	peerId, err := peer.CtxPeerId(ctx)
	if err != nil {
		return nil, err
	}
	isPaymentPeer := func() bool {
		return slices.Contains(c.nodeConf.NodeTypes(peerId), nodeconf.NodeTypePaymentProcessingNode)
	}
	if err = c.syncGrants.AuthorizePeer(peerId, isPaymentPeer, req.Entries); err != nil {
		return nil, err
	}
	results, err := c.syncGrants.Set(ctx, req.Entries)
	if err != nil {
		return nil, err
	}
	return &coordinatorproto.AccountGrantsSetResponse{
		Results: results,
	}, nil
}

// GetSyncReceipt returns a signed sync receipt reflecting the calling account's effective grants.
func (c *coordinator) GetSyncReceipt(ctx context.Context) (resp *coordinatorproto.GetSyncReceiptResponse, err error) {
	accountPubKey, err := peer.CtxPubKey(ctx)
	if err != nil {
		return nil, err
	}
	return c.syncGrants.IssueReceipt(ctx, c.account.SignKey, accountPubKey)
}
