package coordinator

import (
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/aclrecordproto"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/list/listtest"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

const testChildId = "child.id"

// family is a parent space and one child of it, with the coordinator on the real acl service
type family struct {
	*fixture
	// accounts of the parent by their role in it
	parentOwner, parentAdmin, otherAdmin, parentWriter, parentReader *accountdata.AccountKeys
	// childOwner is a Writer of the parent
	childOwner *accountdata.AccountKeys
	// outsider is in neither space
	outsider *accountdata.AccountKeys
}

func newFamily(t *testing.T) *family {
	f := &family{
		fixture:      newAclFixture(t),
		parentOwner:  newAccount(t),
		parentAdmin:  newAccount(t),
		otherAdmin:   newAccount(t),
		parentWriter: newAccount(t),
		parentReader: newAccount(t),
		childOwner:   newAccount(t),
		outsider:     newAccount(t),
	}
	t.Cleanup(func() { f.finish(t) })

	f.newAcl(t, testParentId, f.parentOwner)
	f.putMembers(t, testParentId, f.parentOwner, list.AclPermissionsAdmin, f.parentAdmin, f.otherAdmin)
	f.putMembers(t, testParentId, f.parentOwner, list.AclPermissionsWriter, f.parentWriter, f.childOwner)
	f.putMembers(t, testParentId, f.parentOwner, list.AclPermissionsReader, f.parentReader)
	f.newAcl(t, testChildId, f.childOwner)

	f.expectSpace(spacestatus.StatusEntry{
		SpaceId:       testChildId,
		Identity:      f.childOwner.SignKey.GetPublic().Account(),
		Type:          spacestatus.SpaceTypeRegular,
		HeaderType:    testOrganizationSpaceType,
		IsShareable:   true,
		ParentSpaceId: testParentId,
	})
	f.aclEventLog.EXPECT().AddLog(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return f
}

// childBuilder builds the next record of the child as the account
func (f *family) childBuilder(t *testing.T, account *accountdata.AccountKeys) list.AclRecordBuilder {
	return f.aclOf(t, testChildId, account).RecordBuilder()
}

// addToChild sends a record of the child to the coordinator as the author
func (f *family) addToChild(t *testing.T, author *accountdata.AccountKeys, rec *consensusproto.RawRecord, buildErr error) error {
	_, err := f.addRecord(t, testChildId, author, rec, buildErr)
	return err
}

// add adds accounts to the child directly, as its owner
func (f *family) add(t *testing.T, permissions list.AclPermissions, accounts ...*accountdata.AccountKeys) error {
	return f.addAs(t, f.childOwner, permissions, accounts...)
}

// addAs adds accounts to the child directly, as the author
func (f *family) addAs(t *testing.T, author *accountdata.AccountKeys, permissions list.AclPermissions, accounts ...*accountdata.AccountKeys) error {
	additions := make([]list.AccountAdd, 0, len(accounts))
	for _, account := range accounts {
		additions = append(additions, list.AccountAdd{
			Identity:    account.SignKey.GetPublic(),
			Permissions: permissions,
			Metadata:    []byte("metadata"),
		})
	}
	rec, err := f.childBuilder(t, author).BuildAccountsAdd(list.AccountsAddPayload{Additions: additions})
	return f.addToChild(t, author, rec, err)
}

// remove removes accounts from the child with a read key change, as its owner
func (f *family) remove(t *testing.T, accounts ...*accountdata.AccountKeys) error {
	rec, err := f.childBuilder(t, f.childOwner).BuildAccountRemove(removePayload(t, accounts...))
	return f.addToChild(t, f.childOwner, rec, err)
}

// removeAsParent removes accounts from the child without a read key change, as an account that acts
// on the authority of the parent
func (f *family) removeAsParent(t *testing.T, author *accountdata.AccountKeys, accounts ...*accountdata.AccountKeys) error {
	rec, err := f.childBuilder(t, author).BuildAccountRemoveNoRotate(pubKeys(accounts...))
	return f.addToChild(t, author, rec, err)
}

// changeOwnerAsParent hands the child to one of its members, as an account that acts on the authority
// of the parent
func (f *family) changeOwnerAsParent(t *testing.T, author, newOwner *accountdata.AccountKeys) error {
	rec, err := f.childBuilder(t, author).BuildOwnershipChangeByParent(list.OwnershipChangePayload{
		NewOwner:            newOwner.SignKey.GetPublic(),
		OldOwnerPermissions: list.AclPermissionsAdmin,
	})
	return f.addToChild(t, author, rec, err)
}

func (f *family) childPermissions(t *testing.T, account *accountdata.AccountKeys) list.AclPermissions {
	return permissionsOf(f.aclOf(t, testChildId, f.childOwner), account)
}

// oneRecord builds one record of the child with the contents of the steps. A step builds the record
// that would follow the steps before it.
func (f *family) oneRecord(t *testing.T, author *accountdata.AccountKeys, steps ...func(list.AclRecordBuilder) (*consensusproto.RawRecord, error)) *consensusproto.RawRecord {
	records := f.consensus.log(testChildId)
	head := records[len(records)-1].Id
	var contents []*aclrecordproto.AclContentValue
	for _, step := range steps {
		storage, err := list.NewInMemoryStorage(testChildId, records)
		require.NoError(t, err)
		acl, err := list.BuildAclListWithIdentity(author, storage, recordverifier.NewValidateFull())
		require.NoError(t, err)
		rec, err := step(acl.RecordBuilder())
		require.NoError(t, err)
		record := &consensusproto.Record{}
		require.NoError(t, record.UnmarshalVT(rec.Payload))
		data := &aclrecordproto.AclData{}
		require.NoError(t, data.UnmarshalVT(record.Data))
		contents = append(contents, data.AclContent...)
		records = append(records, listtest.WrapAclRecord(rec))
	}
	data, err := (&aclrecordproto.AclData{AclContent: contents}).MarshalVT()
	require.NoError(t, err)
	identity, err := author.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	payload, err := (&consensusproto.Record{PrevId: head, Identity: identity, Data: data, Timestamp: time.Now().Unix()}).MarshalVT()
	require.NoError(t, err)
	signature, err := author.SignKey.Sign(payload)
	require.NoError(t, err)
	return &consensusproto.RawRecord{Payload: payload, Signature: signature}
}

func TestCoordinator_ChildAdmission(t *testing.T) {
	t.Run("a member of the parent is added, whatever its role there", func(t *testing.T) {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsWriter, f.parentReader, f.parentAdmin))
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentOwner))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentReader))
		assert.Equal(t, list.AclPermissionsReader, f.childPermissions(t, f.parentOwner))
	})
	t.Run("an account that is not in the parent is not added", func(t *testing.T) {
		f := newFamily(t)
		require.ErrorIs(t, f.add(t, list.AclPermissionsReader, f.outsider), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.outsider))
	})
	t.Run("one outsider refuses the whole record", func(t *testing.T) {
		f := newFamily(t)
		require.ErrorIs(t, f.add(t, list.AclPermissionsReader, f.parentReader, f.outsider), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentReader))
	})
	t.Run("a batch that removes one account and adds another takes only a member of the parent", func(t *testing.T) {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentReader))
		batch := func(added *accountdata.AccountKeys) error {
			res, err := f.childBuilder(t, f.childOwner).BuildBatchRequest(list.BatchRequestPayload{
				Removals: removePayload(t, f.parentReader),
				Additions: []list.AccountAdd{{
					Identity:    added.SignKey.GetPublic(),
					Permissions: list.AclPermissionsWriter,
					Metadata:    []byte("metadata"),
				}},
			})
			return f.addToChild(t, f.childOwner, res.Rec, err)
		}
		require.ErrorIs(t, batch(f.outsider), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsReader, f.childPermissions(t, f.parentReader))
		require.NoError(t, batch(f.parentWriter))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentReader))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentWriter))
	})
	t.Run("a record that adds an account and leaves it without a role takes only a member of the parent", func(t *testing.T) {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentReader))
		// the addition gives the account the read key, whatever the record does with its role after
		batch := func(added *accountdata.AccountKeys) error {
			res, err := f.childBuilder(t, f.childOwner).BuildBatchRequest(list.BatchRequestPayload{
				Removals: removePayload(t, f.parentReader),
				Additions: []list.AccountAdd{{
					Identity:    added.SignKey.GetPublic(),
					Permissions: list.AclPermissionsReader,
					Metadata:    []byte("metadata"),
				}},
				Changes: []list.PermissionChangePayload{{
					Identity:    added.SignKey.GetPublic(),
					Permissions: list.AclPermissionsNone,
				}},
			})
			return f.addToChild(t, f.childOwner, res.Rec, err)
		}
		require.ErrorIs(t, batch(f.outsider), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsReader, f.childPermissions(t, f.parentReader))
		require.NoError(t, batch(f.parentWriter))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentReader))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentWriter))
	})
	t.Run("a record that gives an account a role, changes the read key and takes the role back takes only a member of the parent", func(t *testing.T) {
		f := newFamily(t)
		// both accounts were removed from the child, the first one left the parent too
		left, stayed := f.parentReader, f.parentWriter
		require.NoError(t, f.add(t, list.AclPermissionsReader, left, stayed))
		f.putRemoval(t, testParentId, f.parentOwner, left)
		require.NoError(t, f.remove(t, left, stayed))

		// the read key change gives the new key to every account with a role, so to the account too
		record := func(account *accountdata.AccountKeys) *consensusproto.RawRecord {
			setRole := func(permissions list.AclPermissions) func(list.AclRecordBuilder) (*consensusproto.RawRecord, error) {
				return func(builder list.AclRecordBuilder) (*consensusproto.RawRecord, error) {
					return builder.BuildPermissionChange(list.PermissionChangePayload{
						Identity:    account.SignKey.GetPublic(),
						Permissions: permissions,
					})
				}
			}
			return f.oneRecord(t, f.childOwner,
				setRole(list.AclPermissionsReader),
				func(builder list.AclRecordBuilder) (*consensusproto.RawRecord, error) {
					return builder.BuildReadKeyChange(removePayload(t).Change)
				},
				setRole(list.AclPermissionsNone),
			)
		}
		head := f.aclOf(t, testChildId, f.childOwner).Head().Id
		require.ErrorIs(t, f.addToChild(t, f.childOwner, record(left), nil), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, head, f.aclOf(t, testChildId, f.childOwner).Head().Id)
		require.NoError(t, f.addToChild(t, f.childOwner, record(stayed), nil))
		assert.NotEqual(t, head, f.aclOf(t, testChildId, f.childOwner).Head().Id)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, stayed))
	})
	t.Run("nobody is added as a guest, a member of the parent or not, whoever adds it", func(t *testing.T) {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsAdmin, f.parentAdmin))

		// the acl of the child lets its owner and its Admin add any identity as a guest
		for name, author := range map[string]*accountdata.AccountKeys{
			"the owner of the child": f.childOwner,
			"an Admin of the child":  f.parentAdmin,
		} {
			for _, account := range []*accountdata.AccountKeys{f.parentReader, f.outsider} {
				require.ErrorIs(t, f.addAs(t, author, list.AclPermissionsGuest, account), coordinatorproto.ErrGuestRoleNotAllowed, name)
				assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, account), name)
			}
		}
		// the guest role is what refuses a record that also makes an account from outside the parent a member
		rec, err := f.childBuilder(t, f.childOwner).BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{
			{Identity: f.outsider.SignKey.GetPublic(), Permissions: list.AclPermissionsReader, Metadata: []byte("metadata")},
			{Identity: f.parentReader.SignKey.GetPublic(), Permissions: list.AclPermissionsGuest, Metadata: []byte("metadata")},
		}})
		require.ErrorIs(t, f.addToChild(t, f.childOwner, rec, err), coordinatorproto.ErrGuestRoleNotAllowed)
	})
	t.Run("an identity that the acl of the parent holds as a guest is no member of the parent", func(t *testing.T) {
		f := newFamily(t)
		guest := newAccount(t)
		f.putMembers(t, testParentId, f.parentOwner, list.AclPermissionsGuest, guest)
		require.ErrorIs(t, f.add(t, list.AclPermissionsReader, guest), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, guest))
	})
	t.Run("an account with a role that is not known is no member of the parent, and is one of the child", func(t *testing.T) {
		const unknown = list.AclPermissions(99)
		for permissions, member := range map[list.AclPermissions]bool{
			list.AclPermissionsNone:   false,
			list.AclPermissionsGuest:  false,
			list.AclPermissionsReader: true,
			list.AclPermissionsWriter: true,
			list.AclPermissionsAdmin:  true,
			list.AclPermissionsOwner:  true,
			unknown:                   false,
		} {
			assert.Equal(t, member, isMember(permissions), permissions)
		}

		f := newFamily(t)
		stranger := newAccount(t)
		f.putMembers(t, testParentId, f.parentOwner, unknown, stranger)
		require.ErrorIs(t, f.add(t, list.AclPermissionsReader, stranger), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, stranger))

		// the acl gives the keys of the child to an account with any role, so the role is checked as others are
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentReader))
		f.putRemoval(t, testParentId, f.parentOwner, f.parentReader)
		require.NoError(t, f.remove(t, f.parentReader))
		rec, err := f.childBuilder(t, f.childOwner).BuildPermissionChange(list.PermissionChangePayload{
			Identity:    f.parentReader.SignKey.GetPublic(),
			Permissions: unknown,
		})
		require.ErrorIs(t, f.addToChild(t, f.childOwner, rec, err), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentReader))
	})
	t.Run("a join request is taken and accepted only from a member of the parent", func(t *testing.T) {
		f := newFamily(t)
		invite, err := f.childBuilder(t, f.childOwner).BuildInvite()
		require.NoError(t, f.addToChild(t, f.childOwner, invite.InviteRec, err))

		// request posts the request of the joiner and returns its record
		request := func(joiner *accountdata.AccountKeys) (*consensusproto.RawRecordWithId, error) {
			rec, err := f.childBuilder(t, joiner).BuildRequestJoin(list.RequestJoinPayload{
				InviteKey: invite.InviteKey,
				Metadata:  []byte("metadata"),
			})
			return f.addRecord(t, testChildId, joiner, rec, err)
		}
		acceptAs := func(requestId string, permissions list.AclPermissions) error {
			rec, err := f.childBuilder(t, f.childOwner).BuildRequestAccept(list.RequestAcceptPayload{
				RequestRecordId: requestId,
				Permissions:     permissions,
			})
			return f.addToChild(t, f.childOwner, rec, err)
		}
		accept := func(requestId string) error { return acceptAs(requestId, list.AclPermissionsWriter) }
		pending := func() int {
			requests, err := f.aclOf(t, testChildId, f.childOwner).AclState().JoinRecords(false)
			require.NoError(t, err)
			return len(requests)
		}

		// the request of an account that is not in the parent is refused when it is posted
		_, err = request(f.outsider)
		require.ErrorIs(t, err, coordinatorproto.ErrNotParentMember)
		assert.Zero(t, pending())

		// a member of the parent posts its request and is accepted
		posted, err := request(f.parentReader)
		require.NoError(t, err)
		assert.Equal(t, 1, pending())
		require.NoError(t, accept(posted.Id))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentReader))

		// an account that left the parent after it posted its request is not accepted
		posted, err = request(f.parentWriter)
		require.NoError(t, err)
		f.putRemoval(t, testParentId, f.parentOwner, f.parentWriter)
		require.ErrorIs(t, accept(posted.Id), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentWriter))
		// nor without a role, which gives it the read key all the same
		require.ErrorIs(t, acceptAs(posted.Id, list.AclPermissionsNone), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, 1, pending())

		// its pending request does not hold up the records of others
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentAdmin))
	})
	t.Run("an invite is joined only by a member of the parent", func(t *testing.T) {
		f := newFamily(t)
		invite, err := f.childBuilder(t, f.childOwner).BuildInviteAnyone(list.AclPermissionsWriter)
		require.NoError(t, f.addToChild(t, f.childOwner, invite.InviteRec, err))

		join := func(joiner *accountdata.AccountKeys) error {
			rec, err := f.childBuilder(t, joiner).BuildInviteJoinWithoutApprove(list.InviteJoinPayload{
				InviteKey: invite.InviteKey,
				Metadata:  []byte("metadata"),
			})
			return f.addToChild(t, joiner, rec, err)
		}
		require.ErrorIs(t, join(f.outsider), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.outsider))
		require.NoError(t, join(f.parentReader))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentReader))
	})
	t.Run("a member of the child stays one after it left the parent", func(t *testing.T) {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentReader))
		f.putRemoval(t, testParentId, f.parentOwner, f.parentReader)

		rec, err := f.childBuilder(t, f.childOwner).BuildPermissionChange(list.PermissionChangePayload{
			Identity:    f.parentReader.SignKey.GetPublic(),
			Permissions: list.AclPermissionsWriter,
		})
		require.NoError(t, f.addToChild(t, f.childOwner, rec, err))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentReader))
		// it gets the next read keys: of a read key change, and of the removal of another member
		rec, err = f.childBuilder(t, f.childOwner).BuildReadKeyChange(removePayload(t).Change)
		require.NoError(t, f.addToChild(t, f.childOwner, rec, err))
		require.NoError(t, f.add(t, list.AclPermissionsReader, f.parentAdmin))
		require.NoError(t, f.remove(t, f.parentAdmin))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentReader))
		// it is not added again
		require.NoError(t, f.remove(t, f.parentReader))
		require.ErrorIs(t, f.add(t, list.AclPermissionsReader, f.parentReader), coordinatorproto.ErrNotParentMember)
	})
	t.Run("a top-level space takes any account", func(t *testing.T) {
		f := newFamily(t)
		f.expectSpace(spacestatus.StatusEntry{
			SpaceId:     testParentId,
			Identity:    f.parentOwner.SignKey.GetPublic().Account(),
			Type:        spacestatus.SpaceTypeRegular,
			HeaderType:  testOrganizationType,
			IsShareable: true,
		})
		rec, err := f.aclOf(t, testParentId, f.parentOwner).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
			Identity:    f.outsider.SignKey.GetPublic(),
			Permissions: list.AclPermissionsReader,
			Metadata:    []byte("metadata"),
		}}})
		_, err = f.addRecord(t, testParentId, f.parentOwner, rec, err)
		require.NoError(t, err)
	})
	t.Run("without the acl of the parent nobody becomes a member, and the rest goes on", func(t *testing.T) {
		const lostParentId = "lost.parent.id"
		withStatus := func(status int) func() (spacestatus.StatusEntry, error) {
			return func() (spacestatus.StatusEntry, error) {
				return spacestatus.StatusEntry{SpaceId: lostParentId, Type: spacestatus.SpaceTypeRegular, HeaderType: testOrganizationType, Status: status}, nil
			}
		}
		for name, tc := range map[string]struct {
			// parent is what the coordinator holds of the parent
			parent func() (spacestatus.StatusEntry, error)
			err    error
		}{
			"it is yet to reach the network": {withStatus(spacestatus.SpaceStatusCreated), coordinatorproto.ErrParentSpaceNotAvailable},
			"the coordinator does not know the parent": {func() (spacestatus.StatusEntry, error) {
				return spacestatus.StatusEntry{}, coordinatorproto.ErrSpaceNotExists
			}, coordinatorproto.ErrParentSpaceNotAvailable},
			"the deletion of the parent is pending": {withStatus(spacestatus.SpaceStatusDeletionPending), coordinatorproto.ErrParentSpaceDeleted},
			"the deletion of the parent is started": {withStatus(spacestatus.SpaceStatusDeletionStarted), coordinatorproto.ErrParentSpaceDeleted},
			"the parent is deleted":                 {withStatus(spacestatus.SpaceStatusDeleted), coordinatorproto.ErrParentSpaceDeleted},
			// the space status answers Unexpected for an error of the database
			"the status of the parent cannot be read": {func() (spacestatus.StatusEntry, error) {
				return spacestatus.StatusEntry{}, coordinatorproto.ErrUnexpected
			}, coordinatorproto.ErrUnexpected},
		} {
			t.Run(name, func(t *testing.T) {
				fx := newAclFixture(t)
				defer fx.finish(t)
				owner, member, added := newAccount(t), newAccount(t), newAccount(t)
				fx.newAcl(t, testChildId, owner)
				fx.putMembers(t, testChildId, owner, list.AclPermissionsReader, member)
				fx.expectSpace(spacestatus.StatusEntry{
					SpaceId:       testChildId,
					Identity:      owner.SignKey.GetPublic().Account(),
					Type:          spacestatus.SpaceTypeRegular,
					HeaderType:    testOrganizationSpaceType,
					IsShareable:   true,
					ParentSpaceId: lostParentId,
				})
				fx.spaceStatus.EXPECT().Status(gomock.Any(), lostParentId).Return(tc.parent()).AnyTimes()
				fx.aclEventLog.EXPECT().AddLog(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
				add := func(permissions list.AclPermissions) error {
					rec, err := fx.aclOf(t, testChildId, owner).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
						Identity:    added.SignKey.GetPublic(),
						Permissions: permissions,
						Metadata:    []byte("metadata"),
					}}})
					_, err = fx.addRecord(t, testChildId, owner, rec, err)
					return err
				}

				require.ErrorIs(t, add(list.AclPermissionsReader), tc.err)
				// the refusal of the guest role does not depend on the acl of the parent
				require.ErrorIs(t, add(list.AclPermissionsGuest), coordinatorproto.ErrGuestRoleNotAllowed)
				// nobody has the authority of a parent whose acl cannot be read
				keyless, err := fx.aclOf(t, testChildId, added).RecordBuilder().BuildAccountRemoveNoRotate(pubKeys(member))
				_, err = fx.addRecord(t, testChildId, added, keyless, err)
				require.ErrorIs(t, err, tc.err)
				rec, err := fx.aclOf(t, testChildId, owner).RecordBuilder().BuildAccountRemove(removePayload(t, member))
				_, err = fx.addRecord(t, testChildId, owner, rec, err)
				require.NoError(t, err)
				assert.Equal(t, list.AclPermissionsNone, permissionsOf(fx.aclOf(t, testChildId, owner), member))
			})
		}
	})
}

func TestCoordinator_ChildRemovalByParent(t *testing.T) {
	// the child has members of every role of the parent
	newFamilyWithMembers := func(t *testing.T) *family {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsWriter, f.parentWriter, f.parentReader, f.parentAdmin, f.otherAdmin, f.parentOwner))
		return f
	}

	t.Run("the Owner of the parent removes a member without the read key", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		require.NoError(t, f.removeAsParent(t, f.parentOwner, f.parentWriter))

		child := f.aclOf(t, testChildId, f.childOwner)
		assert.Equal(t, list.AclPermissionsNone, permissionsOf(child, f.parentWriter))
		assert.True(t, child.AclState().RotationPending())

		// the owner of the child, who holds the read key, ends the pending rotation
		change := removePayload(t).Change
		rec, err := child.RecordBuilder().BuildReadKeyChange(change)
		require.NoError(t, f.addToChild(t, f.childOwner, rec, err))
		assert.False(t, f.aclOf(t, testChildId, f.childOwner).AclState().RotationPending())
	})
	t.Run("an Admin of the parent removes a member without the read key", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		require.NoError(t, f.removeAsParent(t, f.parentAdmin, f.parentWriter, f.parentReader))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentWriter))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentReader))
	})
	t.Run("an account below Admin in the parent removes nobody", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		for name, author := range map[string]*accountdata.AccountKeys{
			"a Writer of the parent": f.parentWriter,
			"a Reader of the parent": f.parentReader,
			"an outsider":            f.outsider,
			// its permissions in the child give it no such removal
			"the owner of the child": f.childOwner,
		} {
			removed := f.parentReader
			if author == f.parentReader {
				removed = f.parentWriter
			}
			require.ErrorIs(t, f.removeAsParent(t, author, removed), coordinatorproto.ErrParentPermissionDenied, name)
			assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, removed), name)
		}
	})
	t.Run("nobody removes the owner of the child this way", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		// the builder refuses the record; one sent past that check fares no better
		rec, err := f.childBuilder(t, f.parentOwner).BuildAccountRemoveNoRotate(pubKeys(f.childOwner))
		require.ErrorIs(t, err, list.ErrInsufficientPermissions)
		// the role of the Owner of the parent is not too low: no role removes the owner of the child
		require.ErrorIs(t, f.addToChild(t, f.parentOwner, rec, nil), coordinatorproto.ErrForbidden)
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.childOwner))
	})
	t.Run("the Owner of the parent does not remove itself this way", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		rec, err := f.childBuilder(t, f.parentOwner).BuildAccountRemoveNoRotate(pubKeys(f.parentOwner))
		require.ErrorIs(t, err, list.ErrInsufficientPermissions)
		require.ErrorIs(t, f.addToChild(t, f.parentOwner, rec, nil), coordinatorproto.ErrForbidden)
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentOwner))
	})
	t.Run("a top-level space has no such removal", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		f.expectSpace(spacestatus.StatusEntry{
			SpaceId:     testParentId,
			Identity:    f.parentOwner.SignKey.GetPublic().Account(),
			IsShareable: true,
		})
		rec, err := f.aclOf(t, testParentId, f.parentOwner).RecordBuilder().BuildAccountRemoveNoRotate(pubKeys(f.parentReader))
		_, err = f.addRecord(t, testParentId, f.parentOwner, rec, err)
		require.ErrorIs(t, err, list.ErrInsufficientPermissions)
		require.NotErrorIs(t, err, coordinatorproto.ErrParentPermissionDenied)
	})

	t.Run("an Admin of the parent does not remove the Owner or an Admin of the parent", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		require.ErrorIs(t, f.removeAsParent(t, f.parentAdmin, f.otherAdmin), coordinatorproto.ErrParentPermissionDenied)
		require.ErrorIs(t, f.removeAsParent(t, f.parentAdmin, f.parentOwner), coordinatorproto.ErrParentPermissionDenied)
		// one such account refuses the whole record
		require.ErrorIs(t, f.removeAsParent(t, f.parentAdmin, f.parentWriter, f.otherAdmin), coordinatorproto.ErrParentPermissionDenied)
		for _, kept := range []*accountdata.AccountKeys{f.otherAdmin, f.parentOwner, f.parentWriter} {
			assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, kept))
		}
	})
	t.Run("an Admin of the parent removes an account that left the parent", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		f.putRemoval(t, testParentId, f.parentOwner, f.otherAdmin)
		require.NoError(t, f.removeAsParent(t, f.parentAdmin, f.otherAdmin))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.otherAdmin))
	})
	t.Run("the Owner of the parent removes an Admin of the parent", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		require.NoError(t, f.removeAsParent(t, f.parentOwner, f.parentAdmin, f.otherAdmin))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentAdmin))
	})
	t.Run("the owner of the child removes with the read key whoever the child's acl lets it", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		require.NoError(t, f.remove(t, f.parentOwner, f.parentAdmin))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentOwner))
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentAdmin))
	})
}

func TestCoordinator_ChildOwnerChange(t *testing.T) {
	newFamilyWithMembers := func(t *testing.T) *family {
		f := newFamily(t)
		require.NoError(t, f.add(t, list.AclPermissionsWriter, f.parentWriter, f.parentAdmin))
		return f
	}
	// expectOwner expects the document of the child to take the new owner
	expectOwner := func(f *family, newOwner *accountdata.AccountKeys) {
		f.spaceStatus.EXPECT().ChangeOwner(gomock.Any(), testChildId, newOwner.SignKey.GetPublic().Account()).Return(nil)
		f.deletionLog.EXPECT().AddOwnershipChange(gomock.Any(), testChildId, f.childOwner.SignKey.GetPublic().Account(), gomock.Any()).Return("logId", nil)
	}

	t.Run("the Owner of the parent hands the child to one of its members", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		expectOwner(f, f.parentWriter)
		require.NoError(t, f.changeOwnerAsParent(t, f.parentOwner, f.parentWriter))
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.parentWriter))
		assert.Equal(t, list.AclPermissionsAdmin, f.childPermissions(t, f.childOwner))
		// the Owner of the parent got nothing in the child
		assert.Equal(t, list.AclPermissionsNone, f.childPermissions(t, f.parentOwner))
	})
	t.Run("the owner of the child hands it over itself", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		expectOwner(f, f.parentWriter)
		rec, err := f.childBuilder(t, f.childOwner).BuildOwnershipChange(list.OwnershipChangePayload{
			NewOwner:            f.parentWriter.SignKey.GetPublic(),
			OldOwnerPermissions: list.AclPermissionsWriter,
		})
		require.NoError(t, f.addToChild(t, f.childOwner, rec, err))
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.parentWriter))
	})
	t.Run("an account that is not the Owner of the parent changes no owner", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		for name, author := range map[string]*accountdata.AccountKeys{
			"an Admin of the parent":                      f.parentAdmin,
			"an Admin of the parent outside of the child": f.otherAdmin,
			"a Writer of the parent":                      f.parentWriter,
			"an outsider":                                 f.outsider,
		} {
			require.ErrorIs(t, f.changeOwnerAsParent(t, author, f.parentWriter), coordinatorproto.ErrParentPermissionDenied, name)
		}
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.childOwner))
	})
	t.Run("the new owner is a member of the parent, whoever hands the child over", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		// the member of the child left the parent
		f.putRemoval(t, testParentId, f.parentOwner, f.parentWriter)

		require.ErrorIs(t, f.changeOwnerAsParent(t, f.parentOwner, f.parentWriter), coordinatorproto.ErrNotParentMember)
		rec, err := f.childBuilder(t, f.childOwner).BuildOwnershipChange(list.OwnershipChangePayload{
			NewOwner:            f.parentWriter.SignKey.GetPublic(),
			OldOwnerPermissions: list.AclPermissionsAdmin,
		})
		require.ErrorIs(t, f.addToChild(t, f.childOwner, rec, err), coordinatorproto.ErrNotParentMember)
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.childOwner))
		assert.Equal(t, list.AclPermissionsWriter, f.childPermissions(t, f.parentWriter))

		// a member of the child that is in the parent takes it
		expectOwner(f, f.parentAdmin)
		require.NoError(t, f.changeOwnerAsParent(t, f.parentOwner, f.parentAdmin))
	})
	t.Run("the Owner of the parent does not hand the child to the account that owns it", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		// the builder refuses the record; one sent past that check answers that no role allows it
		rec, err := f.childBuilder(t, f.parentOwner).BuildOwnershipChangeByParent(list.OwnershipChangePayload{
			NewOwner:            f.childOwner.SignKey.GetPublic(),
			OldOwnerPermissions: list.AclPermissionsAdmin,
		})
		require.ErrorIs(t, err, list.ErrInsufficientPermissions)
		require.ErrorIs(t, f.addToChild(t, f.parentOwner, rec, nil), coordinatorproto.ErrForbidden)
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.childOwner))
	})
	t.Run("the new owner is a member of the child", func(t *testing.T) {
		f := newFamilyWithMembers(t)
		// the builder refuses the record; one sent past that check fares no better
		rec, err := f.childBuilder(t, f.parentOwner).BuildOwnershipChangeByParent(list.OwnershipChangePayload{
			NewOwner:            f.parentReader.SignKey.GetPublic(),
			OldOwnerPermissions: list.AclPermissionsAdmin,
		})
		require.Error(t, err)
		err = f.addToChild(t, f.parentOwner, rec, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, coordinatorproto.ErrParentPermissionDenied)
		assert.Equal(t, list.AclPermissionsOwner, f.childPermissions(t, f.childOwner))
	})
}

// The refusals that come from the parent reach the client as registered coordinator errors.
func TestRpcHandler_AclAddRecordChild(t *testing.T) {
	f := newFamily(t)
	require.NoError(t, f.add(t, list.AclPermissionsWriter, f.parentWriter, f.parentReader, f.otherAdmin))

	// send sends the record of the child through the rpc handler and returns the code of its error
	send := func(author *accountdata.AccountKeys, rec *consensusproto.RawRecord, buildErr error) uint64 {
		require.NoError(t, buildErr)
		payload, err := rec.MarshalVT()
		require.NoError(t, err)
		resp, err := f.drpcHandler.AclAddRecord(accountCtx(t, author.SignKey.GetPublic()), &coordinatorproto.AclAddRecordRequest{
			SpaceId: testChildId,
			Payload: payload,
		})
		require.Error(t, err)
		assert.Nil(t, resp)
		return rpcerr.Code(err)
	}
	code := func(c coordinatorproto.ErrorCodes) uint64 {
		return uint64(coordinatorproto.ErrorCodes_ErrorOffset) + uint64(c)
	}
	removal := func(author, removed *accountdata.AccountKeys) uint64 {
		rec, err := f.childBuilder(t, author).BuildAccountRemoveNoRotate(pubKeys(removed))
		return send(author, rec, err)
	}
	ownerChange := func(author *accountdata.AccountKeys) uint64 {
		rec, err := f.childBuilder(t, author).BuildOwnershipChangeByParent(list.OwnershipChangePayload{
			NewOwner:            f.parentWriter.SignKey.GetPublic(),
			OldOwnerPermissions: list.AclPermissionsAdmin,
		})
		return send(author, rec, err)
	}
	denied := code(coordinatorproto.ErrorCodes_ParentPermissionDenied)

	assert.Equal(t, denied, removal(f.parentWriter, f.parentReader), "a removal by a Writer of the parent")
	assert.Equal(t, denied, removal(f.outsider, f.parentReader), "a removal by an account that is not in the parent")
	assert.Equal(t, denied, removal(f.parentAdmin, f.otherAdmin), "a removal of an Admin of the parent by another")
	assert.Equal(t, denied, ownerChange(f.parentAdmin), "an owner change by an Admin of the parent")
	assert.Equal(t, denied, ownerChange(f.outsider), "an owner change by an account that is not in the parent")

	rec, err := f.childBuilder(t, f.childOwner).BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
		Identity:    f.outsider.SignKey.GetPublic(),
		Permissions: list.AclPermissionsReader,
		Metadata:    []byte("metadata"),
	}}})
	assert.Equal(t, code(coordinatorproto.ErrorCodes_NotParentMember), send(f.childOwner, rec, err), "an account that is not in the parent added to the child")

	rec, err = f.childBuilder(t, f.childOwner).BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
		Identity:    f.parentAdmin.SignKey.GetPublic(),
		Permissions: list.AclPermissionsGuest,
		Metadata:    []byte("metadata"),
	}}})
	assert.Equal(t, code(coordinatorproto.ErrorCodes_GuestRoleNotAllowed), send(f.childOwner, rec, err), "a member of the parent added to the child as a guest")

	// the builder refuses this record; it is sent past that check
	rec, _ = f.childBuilder(t, f.parentOwner).BuildAccountRemoveNoRotate(pubKeys(f.childOwner))
	assert.Equal(t, code(coordinatorproto.ErrorCodes_Forbidden), send(f.parentOwner, rec, nil), "a removal of the owner of the child by the Owner of the parent")
}
