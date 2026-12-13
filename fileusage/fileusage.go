//go:generate mockgen -destination mock_fileusage/mock_fileusage.go github.com/anyproto/any-sync-coordinator/fileusage FileUsage

// Package fileusage owns the files-v2 storage-limits state: fileV2 brokers
// push absolute durable usage rows and pull the account-pool bounds back to
// authorize uploads locally. Non-1:1 spaces charge the current space owner
// (one document per space, moved atomically on ownership transfer); 1:1 spaces
// charge each uploading member individually (one document per (space, member)).
// The identity total is aggregated on read; in-flight usage never reaches the
// coordinator.
package fileusage

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/nodeconf"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-coordinator/accountlimit"
	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/spacestatus"
)

const CName = "coordinator.fileUsage"

const collName = "fileUsage"

// reportTTL bounds how long a node report can drive the MAX aggregation
// without a refresh. Expired reports fall back to the newest one regardless
// of age (retain-last-accepted), so the TTL only arbitrates between diverging
// live nodes — expiry never zeroes usage.
const reportTTL = time.Hour

var log = logger.NewNamed(CName)

func New() FileUsage {
	return &fileUsage{}
}

type FileUsage interface {
	// Report stores absolute durable usage rows reported by nodeId. Rows for
	// spaces nodeId is not responsible for under the current chash
	// configuration, or spaces already marked deleted, are dropped. Non-1:1
	// spaces are attributed to their current owner in spacestatus under a
	// single space-keyed document; 1:1 spaces keep per-(space, member) slices.
	Report(ctx context.Context, nodeId string, rows []*coordinatorproto.FileUsageRow) error
	// GetLimits returns the absolute account-pool bounds for the charged
	// account in spaceId (the space owner for non-1:1 spaces; identity for 1:1
	// spaces): the cap, the aggregated durable usage across all spaces charged
	// to that identity, the portion contributed by spaceId, and the
	// space-scoped cap (0 = unset).
	GetLimits(ctx context.Context, spaceId, identity string) (*coordinatorproto.FileLimitsGetResponse, error)
	app.ComponentRunnable
}

// nodeReport is one node's last absolute report for a space or (space, member)
// slice. Sizes are int64 in bson (mongo has no uint64); file sizes fit.
type nodeReport struct {
	NodeId    string    `bson:"nodeId"`
	Bytes     int64     `bson:"bytes"`
	Files     int64     `bson:"files"`
	UpdatedAt time.Time `bson:"updatedAt"`
}

type usageDoc struct {
	Id       string       `bson:"_id"` // spaceId (non-1:1) or spaceId + "/" + identity (1:1)
	SpaceId  string       `bson:"spaceId"`
	Identity string       `bson:"identity"`
	PerNode  []nodeReport `bson:"perNode"`
}

type fileUsage struct {
	coll         *mongo.Collection
	nodeConf     nodeconf.Service
	accountLimit accountlimit.AccountLimit
	spaceStatus  spacestatus.SpaceStatus
}

func (f *fileUsage) Name() string { return CName }

func (f *fileUsage) Init(a *app.App) error {
	f.coll = a.MustComponent(db.CName).(db.Database).Db().Collection(collName)
	f.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	f.accountLimit = app.MustComponent[accountlimit.AccountLimit](a)
	f.spaceStatus = app.MustComponent[spacestatus.SpaceStatus](a)
	// deleted spaces must stop counting toward their charged pools
	// immediately, not when the brokers' reports fade out
	f.spaceStatus.RegisterSpaceRemoveHook(f.removeSpaceTx)
	// ownership transfers on non-1:1 spaces move file usage to the new owner
	// inside the same transaction, even when the space is offloaded on brokers
	f.spaceStatus.RegisterOwnerChangeHook(f.changeOwnerTx)
	return nil
}

func (f *fileUsage) Run(ctx context.Context) error {
	_ = f.coll.Database().CreateCollection(ctx, collName)
	_, err := f.coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "identity", Value: 1}}},
		{Keys: bson.D{{Key: "spaceId", Value: 1}}},
	})
	return err
}

func clampInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func addSaturating(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

func (f *fileUsage) Report(ctx context.Context, nodeId string, rows []*coordinatorproto.FileUsageRow) error {
	type sliceKey struct {
		spaceId  string
		identity string
	}
	type sliceVal struct {
		bytes uint64
		files uint64
	}

	// 1. Enforce chash responsibility and dedupe identical (spaceId, identity)
	// pairs in the batch (last occurrence wins, matching prior pull+push semantics).
	var (
		dropped    int
		spaceSet   = make(map[string]struct{}, len(rows))
		spaceIds   = make([]string, 0, len(rows))
		dedupOrder = make([]sliceKey, 0, len(rows))
		deduped    = make(map[sliceKey]sliceVal, len(rows))
	)
	for _, row := range rows {
		if row == nil || row.SpaceId == "" {
			continue
		}
		if !slices.Contains(f.nodeConf.FileV2NodeIds(row.SpaceId), nodeId) {
			dropped++
			continue
		}
		if _, ok := spaceSet[row.SpaceId]; !ok {
			spaceSet[row.SpaceId] = struct{}{}
			spaceIds = append(spaceIds, row.SpaceId)
		}
		k := sliceKey{spaceId: row.SpaceId, identity: row.Identity}
		if _, seen := deduped[k]; !seen {
			dedupOrder = append(dedupOrder, k)
		}
		deduped[k] = sliceVal{bytes: row.DurableBytes, files: row.DurableFilesCount}
	}
	if dropped > 0 {
		log.Info("dropped usage rows from a non-responsible node",
			zap.String("nodeId", nodeId), zap.Int("rows", dropped))
	}
	if len(dedupOrder) == 0 {
		return nil
	}

	// 2. Batch-resolve space types, current owners, and deletion state.
	statuses, err := f.spaceStatus.StatusMany(ctx, spaceIds)
	if err != nil {
		return err
	}

	type ownerAgg struct {
		owner string
		bytes uint64
		files uint64
	}
	var (
		deletedOrder []string
		deletedSet   = make(map[string]struct{})
		ownerOrder   []string
		ownerRows    = make(map[string]*ownerAgg)
		memberKeys   []sliceKey
	)
	for _, k := range dedupOrder {
		v := deduped[k]
		st, hasStatus := statuses[k.spaceId]
		if hasStatus && st.Status == spacestatus.SpaceStatusDeleted {
			// Never resurrect usage docs for a deleted space, and self-repair
			// any stray doc left behind if a prior post-write reconcile failed.
			if _, seen := deletedSet[k.spaceId]; !seen {
				deletedSet[k.spaceId] = struct{}{}
				deletedOrder = append(deletedOrder, k.spaceId)
			}
			continue
		}
		if hasStatus && st.Type != spacestatus.SpaceTypeOneToOne {
			owner := st.Identity
			if owner == "" {
				owner = k.identity
			}
			if owner == "" {
				continue
			}
			agg := ownerRows[k.spaceId]
			if agg == nil {
				agg = &ownerAgg{owner: owner}
				ownerRows[k.spaceId] = agg
				ownerOrder = append(ownerOrder, k.spaceId)
			}
			// Coalesce distinct uploader rows in the same batch so pre-upgrade
			// brokers reporting per-uploader slices sum cleanly into the space doc.
			agg.bytes = addSaturating(agg.bytes, v.bytes)
			agg.files = addSaturating(agg.files, v.files)
			continue
		}
		// 1:1 space (or unregistered space fallback): per-member slice.
		if k.identity == "" {
			continue
		}
		memberKeys = append(memberKeys, k)
	}

	now := time.Now()
	models := make([]mongo.WriteModel, 0, len(deletedOrder)+len(ownerOrder)*3+len(memberKeys)*2)
	for _, spaceId := range deletedOrder {
		models = append(models,
			mongo.NewDeleteManyModel().SetFilter(bson.M{"spaceId": spaceId}))
	}
	for _, spaceId := range ownerOrder {
		agg := ownerRows[spaceId]
		entry := nodeReport{
			NodeId:    nodeId,
			Bytes:     clampInt64(agg.bytes),
			Files:     clampInt64(agg.files),
			UpdatedAt: now,
		}
		models = append(models,
			// Self-healing migration: drop any legacy spaceId/uploader docs
			// once a space-keyed owner doc is written.
			// TODO: remove this DeleteMany once all pre-upgrade filenode2 nodes
			// are rolled out and legacy spaceId/uploader docs have migrated.
			mongo.NewDeleteManyModel().
				SetFilter(bson.M{"spaceId": spaceId, "_id": bson.M{"$ne": spaceId}}),
			mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": spaceId}).
				SetUpdate(bson.M{"$pull": bson.M{"perNode": bson.M{"nodeId": nodeId}}}),
			mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": spaceId}).
				SetUpdate(bson.M{
					"$push": bson.M{"perNode": entry},
					"$set":  bson.M{"spaceId": spaceId, "identity": agg.owner},
				}).
				SetUpsert(true),
		)
	}
	for _, k := range memberKeys {
		v := deduped[k]
		id := k.spaceId + "/" + k.identity
		entry := nodeReport{
			NodeId:    nodeId,
			Bytes:     clampInt64(v.bytes),
			Files:     clampInt64(v.files),
			UpdatedAt: now,
		}
		models = append(models,
			mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": id}).
				SetUpdate(bson.M{"$pull": bson.M{"perNode": bson.M{"nodeId": nodeId}}}),
			mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": id}).
				SetUpdate(bson.M{
					"$push": bson.M{"perNode": entry},
					"$set":  bson.M{"spaceId": k.spaceId, "identity": k.identity},
				}).
				SetUpsert(true),
		)
	}
	if len(models) == 0 {
		return nil
	}
	if _, err = f.coll.BulkWrite(ctx, models); err != nil {
		return err
	}

	// 3. Post-write reconciliation against concurrent removeSpaceTx / changeOwnerTx:
	// Report reads StatusMany outside a multi-document transaction, so a space
	// deletion or ownership transfer that committed between step 2 and BulkWrite
	// could otherwise be overwritten by the upsert above. Re-checking StatusMany
	// after BulkWrite finishes closes both races (zero writes in steady state):
	// - If the space is currently SpaceStatusDeleted, DeleteMany removes any doc
	//   written before removeSpaceTx (if SpaceSign(force=true) later revives the
	//   space, subsequent reports populate fresh usage);
	// - Ownership changes use a CAS filter {"_id": spaceId, "identity": agg.owner}
	//   so a subsequent transfer (alice -> bob -> carol) is never clobbered back.
	writtenSpaces := make([]string, 0, len(ownerOrder)+len(memberKeys))
	writtenSet := make(map[string]struct{}, len(ownerOrder)+len(memberKeys))
	for _, spaceId := range ownerOrder {
		writtenSet[spaceId] = struct{}{}
		writtenSpaces = append(writtenSpaces, spaceId)
	}
	for _, k := range memberKeys {
		if _, ok := writtenSet[k.spaceId]; !ok {
			writtenSet[k.spaceId] = struct{}{}
			writtenSpaces = append(writtenSpaces, k.spaceId)
		}
	}
	if len(writtenSpaces) == 0 {
		return nil
	}
	afterStatuses, err := f.spaceStatus.StatusMany(ctx, writtenSpaces)
	if err != nil {
		return err
	}
	var reconcile []mongo.WriteModel
	for _, spaceId := range writtenSpaces {
		afterSt, ok := afterStatuses[spaceId]
		if !ok {
			continue
		}
		if afterSt.Status == spacestatus.SpaceStatusDeleted {
			reconcile = append(reconcile,
				mongo.NewDeleteManyModel().SetFilter(bson.M{"spaceId": spaceId}))
			continue
		}
		if agg, wasOwner := ownerRows[spaceId]; wasOwner &&
			afterSt.Type != spacestatus.SpaceTypeOneToOne &&
			afterSt.Identity != "" && afterSt.Identity != agg.owner {
			reconcile = append(reconcile,
				mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": spaceId, "identity": agg.owner}).
					SetUpdate(bson.M{"$set": bson.M{"identity": afterSt.Identity}}))
		}
	}
	if len(reconcile) > 0 {
		_, err = f.coll.BulkWrite(ctx, reconcile)
		return err
	}
	return nil
}

func (f *fileUsage) GetLimits(ctx context.Context, spaceId, identity string) (*coordinatorproto.FileLimitsGetResponse, error) {
	charged := identity
	if spaceId != "" {
		entry, err := f.spaceStatus.Status(ctx, spaceId)
		if err != nil && !errors.Is(err, coordinatorproto.ErrSpaceNotExists) {
			return nil, err
		}
		if err == nil && entry.Type != spacestatus.SpaceTypeOneToOne && entry.Identity != "" {
			charged = entry.Identity
		}
	}
	limits, err := f.accountLimit.GetLimits(ctx, charged)
	if err != nil {
		return nil, err
	}
	total, spaceBytes, err := f.accountUsage(ctx, spaceId, charged)
	if err != nil {
		return nil, err
	}
	return &coordinatorproto.FileLimitsGetResponse{
		AccountLimitBytes:      limits.FileStorageBytes,
		AccountTotalUsageBytes: total,
		SpaceLimitBytes:        0,
		SpaceUsageBytes:        spaceBytes,
	}, nil
}

func (f *fileUsage) accountUsage(ctx context.Context, spaceId, identity string) (total, spaceBytes uint64, err error) {
	if identity == "" {
		return 0, 0, nil
	}
	cur, err := f.coll.Find(ctx, bson.M{"identity": identity})
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_ = cur.Close(ctx)
	}()
	now := time.Now()
	for cur.Next(ctx) {
		var doc usageDoc
		if err = cur.Decode(&doc); err != nil {
			return 0, 0, err
		}
		b := effectiveBytes(doc, f.nodeConf.FileV2NodeIds(doc.SpaceId), now)
		total = addSaturating(total, b)
		if spaceId != "" && doc.SpaceId == spaceId {
			spaceBytes = addSaturating(spaceBytes, b)
		}
	}
	return total, spaceBytes, cur.Err()
}

// effectiveBytes reconciles one slice's per-node reports: MAX over unexpired
// reports from the currently responsible pair (over-count, never under-count
// — a lagging node can't unlock headroom a fresher one already charged).
// When none qualify (resharding window before the new pair reports, long-idle
// space) the newest report is retained regardless of age or membership: a
// reshard must never make an identity's usage vanish.
func effectiveBytes(doc usageDoc, memberIds []string, now time.Time) uint64 {
	var best int64
	var found bool
	var newest nodeReport
	for _, r := range doc.PerNode {
		if r.UpdatedAt.After(newest.UpdatedAt) {
			newest = r
		}
		if now.Sub(r.UpdatedAt) < reportTTL && slices.Contains(memberIds, r.NodeId) {
			found = true
			if r.Bytes > best {
				best = r.Bytes
			}
		}
	}
	if !found {
		best = newest.Bytes
	}
	if best < 0 {
		return 0
	}
	return uint64(best)
}

func (f *fileUsage) removeSpaceTx(txCtx mongo.SessionContext, spaceId string) error {
	_, err := f.coll.DeleteMany(txCtx, bson.M{"spaceId": spaceId})
	return err
}

func (f *fileUsage) changeOwnerTx(txCtx mongo.SessionContext, spaceId, newOwnerId string) error {
	_, err := f.coll.UpdateMany(txCtx, bson.M{"spaceId": spaceId}, bson.M{"$set": bson.M{"identity": newOwnerId}})
	return err
}

func (f *fileUsage) Close(_ context.Context) error { return nil }
