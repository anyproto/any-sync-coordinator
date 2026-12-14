package coordinator

import (
	"context"
	"errors"
	"slices"

	"github.com/anyproto/any-sync/commonspace/object/acl/aclrecordproto"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/consensus/consensusproto/consensuserr"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
)

// parentPermissions holds what each account may do in the parent of a child space.
type parentPermissions map[string]list.AclPermissions

func (p parentPermissions) of(account crypto.PubKey) list.AclPermissions {
	return p[string(account.Storage())]
}

// childRecord checks one acl record of a child space against the parent of the space.
type childRecord struct {
	// parent could not be read when parentErr is set. Only a record that depends on the parent is
	// refused for it, so the members of a child can still be removed and its keys rotated.
	parent    parentPermissions
	parentErr error
	// author signed the record
	author crypto.PubKey
	// keyReceivers are the accounts the record gives the read key to: an account it adds, one whose
	// request to join it accepts, one that joins by an invite and every account of its read key changes
	keyReceivers []crypto.PubKey
	// byParent is set when the record leans on the authority of the parent: its author does in the
	// child what no permissions in the child allow
	byParent bool
}

// newChildRecord reads the permissions in the parent before the acl of the child is locked for the
// record. Under that lock the read could wait for the consensus stream to load the parent, while the
// stream waits for the lock to deliver a record of the child.
func (c *coordinator) newChildRecord(ctx context.Context, parentSpaceId string, rec *consensusproto.RawRecord) (*childRecord, error) {
	r, err := readChildRecord(rec)
	if err != nil {
		return nil, err
	}
	r.parentErr = c.acl.ReadState(ctx, parentSpaceId, func(parent *list.AclState) error {
		accounts := parent.CurrentAccounts()
		r.parent = make(parentPermissions, len(accounts))
		for _, account := range accounts {
			r.parent[string(account.PubKey.Storage())] = account.Permissions
		}
		return nil
	})
	if errors.Is(r.parentErr, consensuserr.ErrLogNotFound) {
		r.parentErr = c.parentAclNotFound(ctx, parentSpaceId)
	}
	return r, nil
}

// readChildRecord reads the account that signed the record and the accounts the record gives the read
// key to. The validation of the record verifies the signature against the author.
func readChildRecord(rec *consensusproto.RawRecord) (*childRecord, error) {
	record := &consensusproto.Record{}
	if err := record.UnmarshalVT(rec.Payload); err != nil {
		return nil, err
	}
	author, err := crypto.UnmarshalEd25519PublicKeyProto(record.Identity)
	if err != nil {
		return nil, err
	}
	data := &aclrecordproto.AclData{}
	if err = data.UnmarshalVT(record.Data); err != nil {
		return nil, err
	}
	var receivers [][]byte
	for _, content := range data.GetAclContent() {
		for _, addition := range content.GetAccountsAdd().GetAdditions() {
			receivers = append(receivers, addition.GetIdentity())
		}
		if accept := content.GetRequestAccept(); accept != nil {
			receivers = append(receivers, accept.GetIdentity())
		}
		if join := content.GetInviteJoin(); join != nil {
			receivers = append(receivers, join.GetIdentity())
		}
		// a read key change comes alone or in a removal
		for _, key := range slices.Concat(
			content.GetReadKeyChange().GetAccountKeys(),
			content.GetAccountRemove().GetReadKeyChange().GetAccountKeys(),
		) {
			receivers = append(receivers, key.GetIdentity())
		}
	}
	r := &childRecord{author: author, keyReceivers: make([]crypto.PubKey, 0, len(receivers))}
	for _, receiver := range receivers {
		key, err := crypto.UnmarshalEd25519PublicKeyProto(receiver)
		if err != nil {
			return nil, err
		}
		r.keyReceivers = append(r.keyReceivers, key)
	}
	return r, nil
}

// authorize tells what the parent lets the author of the record do in the child: an Admin or the
// Owner of the parent removes members, the Owner changes the owner.
func (r *childRecord) authorize(author crypto.PubKey) (list.ParentAuthority, error) {
	if r.parentErr != nil {
		return list.ParentAuthority{}, r.parentErr
	}
	r.byParent = true
	permissions := r.parent.of(author)
	return list.ParentAuthority{
		RemoveMembers: permissions.CanManageAccounts(),
		ChangeOwner:   permissions.IsOwner(),
	}, nil
}

// afterValid refuses a valid record that the parent does not allow.
func (r *childRecord) afterValid(before, after *list.AclState) error {
	if err := r.checkAdmission(before, after); err != nil {
		return err
	}
	if err := r.checkNewOwner(before, after); err != nil {
		return err
	}
	if r.byParent {
		return r.checkRemovalRank(before, after)
	}
	return nil
}

// refusal names the error of a record that failed validation. A record on the authority of the
// parent that lacks permissions answers with the error of the parent: its author's role there is too
// low. The Owner of the parent has every authority, so its record asks for what no role allows, and
// answers Forbidden.
func (r *childRecord) refusal(err error) error {
	if !r.byParent || !errors.Is(err, list.ErrInsufficientPermissions) {
		return err
	}
	if r.parent.of(r.author).IsOwner() {
		return coordinatorproto.ErrForbidden
	}
	return coordinatorproto.ErrParentPermissionDenied
}

// checkRemovalRank refuses a removal on the authority of the parent of an account the author could
// not remove from the parent itself: there only the Owner removes an Admin, and nobody the Owner.
func (r *childRecord) checkRemovalRank(before, after *list.AclState) error {
	if r.parent.of(r.author).IsOwner() {
		return nil
	}
	for _, account := range before.CurrentAccounts() {
		if account.Permissions.NoPermissions() || !after.Permissions(account.PubKey).NoPermissions() {
			continue
		}
		if removed := r.parent.of(account.PubKey); removed.IsOwner() || removed.IsAdmin() {
			return coordinatorproto.ErrParentPermissionDenied
		}
	}
	return nil
}

// checkNewOwner refuses a record that makes an account the owner of the child when the account is
// not a member of the parent, whoever writes it: the owner of the child or the Owner of the parent.
func (r *childRecord) checkNewOwner(before, after *list.AclState) error {
	previous, err := before.OwnerPubKey()
	if err != nil {
		return err
	}
	owner, err := after.OwnerPubKey()
	if err != nil {
		return err
	}
	if owner.Equals(previous) {
		return nil
	}
	if r.parentErr != nil {
		return r.parentErr
	}
	if !isMember(r.parent.of(owner)) {
		return coordinatorproto.ErrNotParentMember
	}
	return nil
}

// isMember tells a member of the parent by its role. The identity of a guest key, an account without
// permissions and an account with a role that is not known are no members.
func isMember(permissions list.AclPermissions) bool {
	switch permissions {
	case list.AclPermissionsReader, list.AclPermissionsWriter, list.AclPermissionsAdmin, list.AclPermissionsOwner:
		return true
	}
	return false
}

// inChild tells an account with a role in the child, whatever the role, from the identity of a guest
// key and from an account without permissions.
func inChild(permissions list.AclPermissions) bool {
	return !permissions.NoPermissions() && !permissions.IsGuest()
}

// checkAdmission refuses a record that makes an account a member of the child, gives it the read key
// or posts its request to join, when the account is not a member of the parent. A request is checked
// when it is posted and again when it is accepted, as the account can leave the parent in between.
func (r *childRecord) checkAdmission(before, after *list.AclState) error {
	// an account that gets the key can end the record without a role
	entering := slices.Clone(r.keyReceivers)
	for _, account := range after.CurrentAccounts() {
		if inChild(account.Permissions) {
			entering = append(entering, account.PubKey)
		}
	}
	// an account that was in the child before the record keeps its place and gets its next keys
	entering = slices.DeleteFunc(entering, func(account crypto.PubKey) bool {
		return inChild(before.Permissions(account))
	})
	requests, err := after.JoinRecords(false)
	if err != nil {
		return err
	}
	for _, request := range requests {
		if pending, err := before.Record(request.RequestIdentity); err != nil || pending.RecordId != request.RecordId {
			entering = append(entering, request.RequestIdentity)
		}
	}
	for _, account := range entering {
		if r.parentErr != nil {
			return r.parentErr
		}
		if !isMember(r.parent.of(account)) {
			return coordinatorproto.ErrNotParentMember
		}
	}
	return nil
}
