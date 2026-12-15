package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/anyproto/any-sync-coordinator/config"
	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/syncgrants"
)

const (
	defaultConfigPath           = "etc/any-sync-coordinator.yml"
	spacesCollName              = "spaces"
	maxValidUntilUnix uint64    = 4102444800 // 2100-01-01T00:00:00Z
	emptyDBGuardName            = "cli.emptydbguard"
)

type globalArgs struct {
	configPath   string
	rest         []string
	showVersion  bool
	showHelp     bool
	allowEmptyDB bool
}

type setOptions struct {
	configPath     string
	identity       string
	identitiesFile string
	perms          string
	spaces         string
	validUntil     string
	ttl            time.Duration
	revision       uint64
	clear          bool
	permsSet       bool
	spacesSet      bool
	allowPast      bool
	allowEmptyDB   bool
}

type adminBatchStore interface {
	StoredRevision(ctx context.Context, identity, source string) (uint64, error)
	Set(ctx context.Context, entries []*coordinatorproto.AccountGrantsEntry) ([]*coordinatorproto.AccountGrantsResult, error)
}

type adminBatchArgs struct {
	out        io.Writer
	identities []string
	grants     []*authproto.Grant
	revision   uint64
	nowMs      uint64
	chunkSize  int
}

type getOptions struct {
	configPath   string
	identity     string
	allowEmptyDB bool
}

type expiryOptions struct {
	validUntil string
	ttl        time.Duration
	allowClear bool
	allowPast  bool
}

type cohortGrantOptions struct {
	configPath   string
	validUntil   string
	ttl          time.Duration
	allowPast    bool
	allowEmptyDB bool
	force        bool
}

type rowView struct {
	Identity  string      `json:"identity"`
	Source    string      `json:"source"`
	UpdatedAt time.Time   `json:"updatedAt"`
	Grants    []grantView `json:"grants"`
	Revision  uint64      `json:"revision"`
}

type grantView struct {
	Perms      []string `json:"perms"`
	Spaces     []string `json:"spaces,omitempty"`
	ValidUntil uint64   `json:"validUntil"`
	AllSpaces  bool     `json:"allSpaces,omitempty"`
}

type emptyDBGuard struct {
	ctx          context.Context
	db           db.Database
	allowEmptyDB bool
}

func (g *emptyDBGuard) Init(_ *app.App) error {
	if g.allowEmptyDB {
		return nil
	}
	count, err := g.db.Db().Collection(spacesCollName).CountDocuments(
		g.ctx,
		bson.D{},
		options.Count().SetLimit(1),
	)
	if err != nil {
		_ = g.db.Db().Client().Disconnect(g.ctx)
		return err
	}
	if count == 0 {
		_ = g.db.Db().Client().Disconnect(g.ctx)
		return fmt.Errorf("database %q has 0 documents in %q collection (pass --allow-empty-db to override)",
			g.db.Db().Name(), spacesCollName)
	}
	return nil
}

func (g *emptyDBGuard) Name() string {
	return emptyDBGuardName
}

type storeHandle struct {
	app    *app.App
	db     db.Database
	grants syncgrants.SyncGrants
}

func (h *storeHandle) close(ctx context.Context) {
	_ = h.app.Close(ctx)
	if h.db != nil && h.db.Db() != nil {
		_ = h.db.Db().Client().Disconnect(ctx)
	}
}

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "any-sync-grants: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	parsed, err := parseGlobalArgs(args)
	if err != nil {
		return err
	}
	if parsed.showVersion {
		fmt.Fprintln(out, app.AppName)
		fmt.Fprintln(out, app.Version())
		fmt.Fprintln(out, app.VersionDescription())
		return nil
	}
	if parsed.showHelp || len(parsed.rest) == 0 {
		printUsage(out)
		if parsed.showHelp {
			return nil
		}
		return errors.New("subcommand required: expected set, get, or cohort")
	}

	switch parsed.rest[0] {
	case "set":
		return runSet(ctx, parsed, parsed.rest[1:], out)
	case "get":
		return runGet(ctx, parsed, parsed.rest[1:], out)
	case "cohort":
		return runCohort(ctx, parsed, parsed.rest[1:], out)
	default:
		return fmt.Errorf("unknown subcommand %q: expected set, get, or cohort", parsed.rest[0])
	}
}

func parseGlobalArgs(args []string) (parsed globalArgs, err error) {
	parsed.configPath = defaultConfigPath
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			parsed.rest = args[i:]
			return parsed, nil
		}
		switch {
		case arg == "-h" || arg == "--help":
			parsed.showHelp = true
			return parsed, nil
		case arg == "-v" || arg == "--version":
			parsed.showVersion = true
			return parsed, nil
		case arg == "--allow-empty-db":
			parsed.allowEmptyDB = true
		case arg == "-c" || arg == "--config":
			if i+1 >= len(args) {
				return globalArgs{}, fmt.Errorf("flag %s requires a value", arg)
			}
			parsed.configPath = args[i+1]
			i++
		case strings.HasPrefix(arg, "-c="):
			parsed.configPath = strings.TrimPrefix(arg, "-c=")
		case strings.HasPrefix(arg, "--config="):
			parsed.configPath = strings.TrimPrefix(arg, "--config=")
		default:
			return globalArgs{}, fmt.Errorf("unknown flag %s before subcommand", arg)
		}
	}
	return parsed, nil
}

func printUsage(out io.Writer) {
	fmt.Fprintln(out, "Usage: any-sync-grants [-c config.yml] [--allow-empty-db] <subcommand> [flags]")
	fmt.Fprintln(out, "Subcommands:")
	fmt.Fprintln(out, "  set              Set or clear admin sync grants for one or more identities")
	fmt.Fprintln(out, "  get              Print stored grant rows for an identity")
	fmt.Fprintln(out, "  cohort snapshot  Freeze the live tech-account transition cohort")
	fmt.Fprintln(out, "  cohort grant     Apply transition grants to the frozen cohort")
	fmt.Fprintln(out, "  cohort apply     Freeze cohort if not frozen and apply transition grants")
	fmt.Fprintln(out, "  cohort reconcile Reconcile active transition grants against live tech spaces")
	fmt.Fprintln(out, "  cohort drop      Drop the frozen transition cohort collection")
}

func bootstrapStore(ctx context.Context, configPath string, allowEmptyDB bool) (*storeHandle, error) {
	conf, err := config.NewFromFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", configPath, err)
	}
	database := db.New()
	guard := &emptyDBGuard{
		ctx:          ctx,
		db:           database,
		allowEmptyDB: allowEmptyDB,
	}
	sg := syncgrants.New()
	a := new(app.App)
	a.Register(conf).Register(database).Register(guard).Register(sg)
	if err = a.Start(ctx); err != nil {
		return nil, fmt.Errorf("start store: %w", err)
	}
	return &storeHandle{
		app:    a,
		db:     database,
		grants: sg,
	}, nil
}

func runSet(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("set", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := setOptions{}
	fs.StringVar(&opts.configPath, "c", globals.configPath, "path to coordinator config file")
	fs.StringVar(&opts.identity, "identity", "", "target account identity")
	fs.StringVar(&opts.identitiesFile, "identities-file", "", "file with one account identity per line")
	fs.StringVar(&opts.perms, "perms", "syncWrite,fileWrite", "comma-separated permissions (syncWrite,fileWrite)")
	fs.StringVar(&opts.spaces, "spaces", "", "optional comma-separated space IDs (defaults to allSpaces)")
	fs.StringVar(&opts.validUntil, "valid-until", "", "grant expiration as unix seconds or RFC3339")
	fs.DurationVar(&opts.ttl, "ttl", 0, "grant duration from now (e.g. 720h)")
	fs.Uint64Var(&opts.revision, "revision", 0, "explicit revision (defaults to max(storedRevision+1, nowUnixMilli))")
	fs.BoolVar(&opts.clear, "clear", false, "tombstone empty grants while advancing revision")
	fs.BoolVar(&opts.allowPast, "allow-past", false, "allow past --valid-until timestamps")
	fs.BoolVar(&opts.allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "perms":
			opts.permsSet = true
		case "spaces":
			opts.spacesSet = true
		}
	})

	identities, err := collectIdentities(opts.identity, opts.identitiesFile)
	if err != nil {
		return err
	}
	grants, err := buildAdminGrants(opts, time.Now())
	if err != nil {
		return err
	}

	handle, err := bootstrapStore(ctx, opts.configPath, opts.allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)

	if err := applyAdminBatches(ctx, handle.grants, adminBatchArgs{
		out:        out,
		identities: identities,
		grants:     grants,
		revision:   opts.revision,
		nowMs:      uint64(max(1, time.Now().UnixMilli())),
		chunkSize:  syncgrants.MaxBatchEntries,
	}); err != nil {
		return err
	}
	fmt.Fprintf(out, "applied %s grants for %d account(s)\n", syncgrants.SourceAdmin, len(identities))
	return nil
}

func applyAdminBatches(ctx context.Context, store adminBatchStore, batch adminBatchArgs) error {
	chunkSize := batch.chunkSize
	if chunkSize <= 0 {
		chunkSize = syncgrants.MaxBatchEntries
	}
	var failures []string
	reportAndWrap := func(err error) error {
		if len(failures) == 0 {
			return err
		}
		for _, f := range failures {
			fmt.Fprintf(batch.out, "non-applied entry before error: %s\n", f)
		}
		return fmt.Errorf("%w (after %d non-applied entries: %s)", err, len(failures), strings.Join(failures, "; "))
	}
	for start := 0; start < len(batch.identities); start += chunkSize {
		chunk := batch.identities[start:min(start+chunkSize, len(batch.identities))]
		entries := make([]*coordinatorproto.AccountGrantsEntry, len(chunk))
		for i, id := range chunk {
			rev := batch.revision
			if rev == 0 {
				storedRev, revErr := store.StoredRevision(ctx, id, syncgrants.SourceAdmin)
				if revErr != nil {
					return reportAndWrap(revErr)
				}
				rev = max(storedRev+1, batch.nowMs)
			}
			entries[i] = &coordinatorproto.AccountGrantsEntry{
				Identity: id,
				Source:   syncgrants.SourceAdmin,
				Grants:   batch.grants,
				Revision: rev,
			}
		}
		results, setErr := store.Set(ctx, entries)
		if setErr != nil {
			return reportAndWrap(setErr)
		}
		for i, res := range results {
			if res.Status != coordinatorproto.AccountGrantsStatus_GrantsApplied {
				failures = append(failures, fmt.Sprintf("identity %s status %s (storedRevision=%d)",
					chunk[i], res.Status.String(), res.StoredRevision))
			}
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("%d of %d entries not applied: %s",
			len(failures), len(batch.identities), strings.Join(failures, "; "))
	}
	return nil
}

func runGet(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := getOptions{}
	fs.StringVar(&opts.configPath, "c", globals.configPath, "path to coordinator config file")
	fs.StringVar(&opts.identity, "identity", "", "account identity to inspect")
	fs.BoolVar(&opts.allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	id := strings.TrimSpace(opts.identity)
	if id == "" {
		return errors.New("--identity is required")
	}
	if !syncgrants.IsValidAccountIdentity(id) {
		return fmt.Errorf("invalid account identity %q", id)
	}

	handle, err := bootstrapStore(ctx, opts.configPath, opts.allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)

	rows, err := handle.grants.Get(ctx, id)
	if err != nil {
		return err
	}
	views := make([]rowView, len(rows))
	for i, r := range rows {
		views[i] = toRowView(r)
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(views)
}

func runCohort(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("cohort action required: expected snapshot, grant, apply, reconcile, or drop")
	}
	switch args[0] {
	case "snapshot":
		return runCohortSnapshot(ctx, globals, args[1:], out)
	case "grant":
		return runCohortGrantOnly(ctx, globals, args[1:], out)
	case "apply":
		return runCohortApply(ctx, globals, args[1:], out)
	case "reconcile":
		return runCohortReconcile(ctx, globals, args[1:], out)
	case "drop":
		return runCohortDrop(ctx, globals, args[1:], out)
	default:
		return fmt.Errorf("unknown cohort action %q: expected snapshot, grant, apply, reconcile, or drop", args[0])
	}
}

func runCohortSnapshot(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cohort snapshot", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath string
	var allowEmptyDB bool
	fs.StringVar(&configPath, "c", globals.configPath, "path to coordinator config file")
	fs.BoolVar(&allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	handle, err := bootstrapStore(ctx, configPath, allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)

	res, err := handle.grants.CohortSnapshot(ctx)
	if err != nil {
		return err
	}
	state := "frozen"
	if res.AlreadyFrozen {
		state = "already frozen"
	}
	fmt.Fprintf(out, "cohort snapshot %s (%d account(s))\n", state, res.Accounts)
	return nil
}

func runCohortGrantOnly(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	opts, validUntil, err := parseCohortGrantArgs("cohort grant", globals, args)
	if err != nil {
		return err
	}
	handle, err := bootstrapStore(ctx, opts.configPath, opts.allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)
	applied, err := handle.grants.CohortGrant(ctx, validUntil, opts.force)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "applied %s grants for %d cohort account(s)\n", syncgrants.SourceTransition, applied)
	return nil
}

func runCohortApply(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	opts, validUntil, err := parseCohortGrantArgs("cohort apply", globals, args)
	if err != nil {
		return err
	}
	handle, err := bootstrapStore(ctx, opts.configPath, opts.allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)
	applied, err := handle.grants.CohortApply(ctx, validUntil, opts.force)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "applied %s grants for %d cohort account(s)\n", syncgrants.SourceTransition, applied)
	return nil
}

func parseCohortGrantArgs(name string, globals globalArgs, args []string) (opts cohortGrantOptions, validUntil uint64, err error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.configPath, "c", globals.configPath, "path to coordinator config file")
	fs.StringVar(&opts.validUntil, "valid-until", "", "transition grant expiration as unix seconds or RFC3339")
	fs.DurationVar(&opts.ttl, "ttl", 0, "transition grant duration from now (e.g. 2160h)")
	fs.BoolVar(&opts.allowPast, "allow-past", false, "allow past --valid-until timestamps")
	fs.BoolVar(&opts.allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	fs.BoolVar(&opts.force, "force", false, "override previously recorded cohort validUntil")
	if err = fs.Parse(args); err != nil {
		return cohortGrantOptions{}, 0, err
	}
	if fs.NArg() > 0 {
		return cohortGrantOptions{}, 0, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	validUntil, err = parseValidUntil(expiryOptions{
		validUntil: opts.validUntil,
		ttl:        opts.ttl,
		allowClear: false,
		allowPast:  opts.allowPast,
	}, time.Now())
	if err != nil {
		return cohortGrantOptions{}, 0, err
	}
	return opts, validUntil, nil
}

func runCohortReconcile(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cohort reconcile", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath string
	var allowEmptyDB bool
	fs.StringVar(&configPath, "c", globals.configPath, "path to coordinator config file")
	fs.BoolVar(&allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	handle, err := bootstrapStore(ctx, configPath, allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)

	res, err := handle.grants.CohortReconcile(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "reconciled transition grants: tombstoned %d of %d active account(s)\n",
		res.Tombstoned, res.Checked)
	return nil
}

func runCohortDrop(ctx context.Context, globals globalArgs, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cohort drop", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath string
	var allowEmptyDB bool
	fs.StringVar(&configPath, "c", globals.configPath, "path to coordinator config file")
	fs.BoolVar(&allowEmptyDB, "allow-empty-db", globals.allowEmptyDB, "allow running when spaces collection is empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	handle, err := bootstrapStore(ctx, configPath, allowEmptyDB)
	if err != nil {
		return err
	}
	defer handle.close(ctx)

	if err = handle.grants.CohortDrop(ctx); err != nil {
		return err
	}
	fmt.Fprintln(out, "dropped transition cohort")
	return nil
}

func collectIdentities(single, filePath string) ([]string, error) {
	seen := make(map[string]struct{})
	var ids []string
	add := func(raw string) error {
		id := strings.TrimSpace(raw)
		if id == "" || strings.HasPrefix(id, "#") {
			return nil
		}
		if !syncgrants.IsValidAccountIdentity(id) {
			return fmt.Errorf("invalid account identity %q", id)
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
		return nil
	}

	if strings.TrimSpace(single) != "" {
		if err := add(single); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(filePath) != "" {
		f, err := os.Open(filePath)
		if err != nil {
			return nil, fmt.Errorf("open identities file: %w", err)
		}
		defer func() {
			_ = f.Close()
		}()
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			if err := add(scanner.Text()); err != nil {
				return nil, err
			}
		}
		if err := scanner.Err(); err != nil {
			return nil, fmt.Errorf("read identities file: %w", err)
		}
	}
	if len(ids) == 0 {
		return nil, errors.New("--identity or --identities-file with at least one identity is required")
	}
	return ids, nil
}

func buildAdminGrants(opts setOptions, now time.Time) ([]*authproto.Grant, error) {
	if opts.clear {
		if opts.validUntil != "" || opts.ttl != 0 || opts.permsSet || opts.spacesSet || opts.spaces != "" {
			return nil, errors.New("cannot combine --clear with --valid-until, --ttl, --perms, or --spaces")
		}
		return nil, nil
	}
	validUntil, err := parseValidUntil(expiryOptions{
		validUntil: opts.validUntil,
		ttl:        opts.ttl,
		allowClear: true,
		allowPast:  opts.allowPast,
	}, now)
	if err != nil {
		return nil, err
	}
	var permNames []string
	if strings.TrimSpace(opts.perms) != "" {
		permNames = strings.Split(opts.perms, ",")
	}
	perms, err := syncgrants.ParsePermNames(permNames)
	if err != nil {
		return nil, err
	}
	g := &authproto.Grant{
		Perms:      perms,
		ValidUntil: validUntil,
	}
	if strings.TrimSpace(opts.spaces) == "" {
		g.Scope = &authproto.Grant_AllSpaces{AllSpaces: true}
	} else {
		rawSpaces := strings.Split(opts.spaces, ",")
		spaces := make([]string, 0, len(rawSpaces))
		for _, sp := range rawSpaces {
			trimmed := strings.TrimSpace(sp)
			if trimmed == "" {
				return nil, errors.New("--spaces cannot contain empty space IDs")
			}
			spaces = append(spaces, trimmed)
		}
		slices.Sort(spaces)
		spaces = slices.Compact(spaces)
		g.Scope = &authproto.Grant_Spaces{
			Spaces: &authproto.SpaceList{SpaceIds: spaces},
		}
	}
	return []*authproto.Grant{g}, nil
}

func parseValidUntil(opts expiryOptions, now time.Time) (uint64, error) {
	if opts.validUntil != "" && opts.ttl != 0 {
		return 0, errors.New("cannot combine --valid-until and --ttl")
	}
	if opts.validUntil == "" && opts.ttl == 0 {
		if opts.allowClear {
			return 0, errors.New("either --valid-until, --ttl, or --clear is required")
		}
		return 0, errors.New("either --valid-until or --ttl is required")
	}
	nowUnix := uint64(max(0, now.Unix()))
	if opts.ttl != 0 {
		if opts.ttl < time.Second {
			return 0, errors.New("--ttl must be >= 1s")
		}
		ts := now.Add(opts.ttl).Unix()
		if ts <= 0 {
			return 0, errors.New("computed --ttl expiration must be > 0")
		}
		v := uint64(ts)
		if v >= maxValidUntilUnix {
			return 0, fmt.Errorf("computed --ttl expiration %d must be < %d (2100-01-01T00:00:00Z)", v, maxValidUntilUnix)
		}
		return v, nil
	}
	if v, err := strconv.ParseUint(opts.validUntil, 10, 64); err == nil {
		if v == 0 {
			return 0, errors.New("--valid-until must be > 0")
		}
		if v >= maxValidUntilUnix {
			return 0, fmt.Errorf("invalid --valid-until %d: must be < %d (2100-01-01T00:00:00Z)", v, maxValidUntilUnix)
		}
		if !opts.allowPast && v <= nowUnix {
			return 0, fmt.Errorf("invalid --valid-until %d: timestamp must be in the future (pass --allow-past to override)", v)
		}
		return v, nil
	}
	if tm, err := time.Parse(time.RFC3339Nano, opts.validUntil); err == nil {
		if tm.Unix() <= 0 {
			return 0, errors.New("--valid-until timestamp must be after unix epoch")
		}
		v := uint64(tm.Unix())
		if v >= maxValidUntilUnix {
			return 0, fmt.Errorf("invalid --valid-until %q: must be before 2100-01-01T00:00:00Z", opts.validUntil)
		}
		if !opts.allowPast && v <= nowUnix {
			return 0, fmt.Errorf("invalid --valid-until %q: timestamp must be in the future (pass --allow-past to override)", opts.validUntil)
		}
		return v, nil
	}
	return 0, fmt.Errorf("invalid --valid-until %q: expected unix seconds or RFC3339 timestamp", opts.validUntil)
}

func toRowView(r syncgrants.StoredGrants) rowView {
	grants := make([]grantView, len(r.Grants))
	for i, g := range r.Grants {
		perms := make([]string, 0, len(g.Perms))
		for _, p := range g.Perms {
			switch p {
			case authproto.Permission_SyncWrite:
				perms = append(perms, syncgrants.PermSyncWrite)
			case authproto.Permission_FileWrite:
				perms = append(perms, syncgrants.PermFileWrite)
			default:
				perms = append(perms, p.String())
			}
		}
		gv := grantView{
			Perms:      perms,
			ValidUntil: g.ValidUntil,
			AllSpaces:  g.GetAllSpaces(),
		}
		if sp := g.GetSpaces(); sp != nil {
			gv.Spaces = slices.Clone(sp.SpaceIds)
		}
		grants[i] = gv
	}
	return rowView{
		Identity:  r.Identity,
		Source:    r.Source,
		Revision:  r.Revision,
		UpdatedAt: r.UpdatedAt,
		Grants:    grants,
	}
}
