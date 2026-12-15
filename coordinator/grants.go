package coordinator

import (
	"context"
	"slices"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/nodeconf"

	"github.com/anyproto/any-sync-coordinator/syncgrants"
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

func (c *coordinator) checkAclAddRecordWrite(ctx context.Context, spaceId string) error {
	if c.syncGrants.Mode() == syncgrants.ModeOpen {
		return nil
	}
	if peerId, err := peer.CtxPeerId(ctx); err == nil && len(c.nodeConf.NodeTypes(peerId)) > 0 {
		return nil
	}
	var identity string
	if pubKey, err := peer.CtxPubKey(ctx); err == nil {
		identity = pubKey.Account()
	}
	return c.syncGrants.CheckWrite(ctx, identity, spaceId, syncgrants.OpAclAddRecord)
}
