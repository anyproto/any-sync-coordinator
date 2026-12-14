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

	"github.com/anyproto/any-sync-coordinator/config"
	"github.com/anyproto/any-sync-coordinator/db"
	"github.com/anyproto/any-sync-coordinator/syncgrants"
)

const defaultConfigPath = "etc/any-sync-coordinator.yml"

type globalArgs struct {
	configPath  string
	rest        []string
	showVersion bool
	showHelp    bool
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
}

type getOptions struct {
	configPath string
	identity   string
}

type cohortGrantOptions struct {
	configPath string
	validUntil string
	ttl        time.Duration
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
		return runSet(ctx, parsed.configPath, parsed.rest[1:], out)
	case "get":
		return runGet(ctx, parsed.configPath, parsed.rest[1:], out)
	case "cohort":
		return runCohort(ctx, parsed.configPath, parsed.rest[1:], out)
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
	fmt.Fprintln(out, "Usage: any-sync-grants [-c config.yml] <subcommand> [flags]")
	fmt.Fprintln(out, "Subcommands:")
	fmt.Fprintln(out, "  set              Set or clear admin sync grants for one or more identities")
	fmt.Fprintln(out, "  get              Print stored grant rows for an identity")
	fmt.Fprintln(out, "  cohort snapshot  Freeze the live tech-account transition cohort")
	fmt.Fprintln(out, "  cohort grant     Apply transition grants to the frozen cohort")
	fmt.Fprintln(out, "  cohort apply     Freeze cohort if not frozen and apply transition grants")
	fmt.Fprintln(out, "  cohort drop      Drop the frozen transition cohort collection")
}

func bootstrapStore(ctx context.Context, configPath string) (a *app.App, sg syncgrants.SyncGrants, err error) {
	conf, err := config.NewFromFile(configPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read config %q: %w", configPath, err)
	}
	sg = syncgrants.New()
	a = new(app.App)
	a.Register(conf).Register(db.New()).Register(sg)
	if err = a.Start(ctx); err != nil {
		return nil, nil, fmt.Errorf("start store: %w", err)
	}
	return a, sg, nil
}

func runSet(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("set", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := setOptions{}
	fs.StringVar(&opts.configPath, "c", defaultConf, "path to coordinator config file")
	fs.StringVar(&opts.identity, "identity", "", "target account identity")
	fs.StringVar(&opts.identitiesFile, "identities-file", "", "file with one account identity per line")
	fs.StringVar(&opts.perms, "perms", "syncWrite,fileWrite", "comma-separated permissions (syncWrite,fileWrite)")
	fs.StringVar(&opts.spaces, "spaces", "", "optional comma-separated space IDs (defaults to allSpaces)")
	fs.StringVar(&opts.validUntil, "valid-until", "", "grant expiration as unix seconds or RFC3339")
	fs.DurationVar(&opts.ttl, "ttl", 0, "grant duration from now (e.g. 720h)")
	fs.Uint64Var(&opts.revision, "revision", 0, "explicit revision (defaults to max(storedRevision+1, nowUnixMilli))")
	fs.BoolVar(&opts.clear, "clear", false, "tombstone empty grants while advancing revision")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	identities, err := collectIdentities(opts.identity, opts.identitiesFile)
	if err != nil {
		return err
	}
	grants, err := buildAdminGrants(opts, time.Now())
	if err != nil {
		return err
	}

	a, sg, err := bootstrapStore(ctx, opts.configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()

	nowMs := uint64(max(1, time.Now().UnixMilli()))
	for start := 0; start < len(identities); start += syncgrants.MaxBatchEntries {
		chunk := identities[start:min(start+syncgrants.MaxBatchEntries, len(identities))]
		entries := make([]*coordinatorproto.AccountGrantsEntry, len(chunk))
		for i, id := range chunk {
			rev := opts.revision
			if rev == 0 {
				storedRev, revErr := sg.StoredRevision(ctx, id, syncgrants.SourceAdmin)
				if revErr != nil {
					return revErr
				}
				rev = max(storedRev+1, nowMs)
			}
			entries[i] = &coordinatorproto.AccountGrantsEntry{
				Identity: id,
				Source:   syncgrants.SourceAdmin,
				Grants:   grants,
				Revision: rev,
			}
		}
		results, setErr := sg.Set(ctx, entries)
		if setErr != nil {
			return setErr
		}
		for i, res := range results {
			if res.Status != coordinatorproto.AccountGrantsStatus_GrantsApplied {
				return fmt.Errorf("identity %s status %s (storedRevision=%d)",
					chunk[i], res.Status.String(), res.StoredRevision)
			}
		}
	}
	fmt.Fprintf(out, "applied %s grants for %d account(s)\n", syncgrants.SourceAdmin, len(identities))
	return nil
}

func runGet(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := getOptions{}
	fs.StringVar(&opts.configPath, "c", defaultConf, "path to coordinator config file")
	fs.StringVar(&opts.identity, "identity", "", "account identity to inspect")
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

	a, sg, err := bootstrapStore(ctx, opts.configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()

	rows, err := sg.Get(ctx, id)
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

func runCohort(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("cohort action required: expected snapshot, grant, apply, or drop")
	}
	switch args[0] {
	case "snapshot":
		return runCohortSnapshot(ctx, defaultConf, args[1:], out)
	case "grant":
		return runCohortGrantOnly(ctx, defaultConf, args[1:], out)
	case "apply":
		return runCohortApply(ctx, defaultConf, args[1:], out)
	case "drop":
		return runCohortDrop(ctx, defaultConf, args[1:], out)
	default:
		return fmt.Errorf("unknown cohort action %q: expected snapshot, grant, apply, or drop", args[0])
	}
}

func runCohortSnapshot(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cohort snapshot", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath string
	fs.StringVar(&configPath, "c", defaultConf, "path to coordinator config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	a, sg, err := bootstrapStore(ctx, configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()

	res, err := sg.CohortSnapshot(ctx)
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

func runCohortGrantOnly(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	configPath, validUntil, err := parseCohortGrantArgs("cohort grant", defaultConf, args)
	if err != nil {
		return err
	}
	a, sg, err := bootstrapStore(ctx, configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()
	applied, err := sg.CohortGrant(ctx, validUntil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "applied %s grants for %d cohort account(s)\n", syncgrants.SourceTransition, applied)
	return nil
}

func runCohortApply(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	configPath, validUntil, err := parseCohortGrantArgs("cohort apply", defaultConf, args)
	if err != nil {
		return err
	}
	a, sg, err := bootstrapStore(ctx, configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()
	applied, err := sg.CohortApply(ctx, validUntil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "applied %s grants for %d cohort account(s)\n", syncgrants.SourceTransition, applied)
	return nil
}

func parseCohortGrantArgs(name, defaultConf string, args []string) (configPath string, validUntil uint64, err error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := cohortGrantOptions{}
	fs.StringVar(&opts.configPath, "c", defaultConf, "path to coordinator config file")
	fs.StringVar(&opts.validUntil, "valid-until", "", "transition grant expiration as unix seconds or RFC3339")
	fs.DurationVar(&opts.ttl, "ttl", 0, "transition grant duration from now (e.g. 2160h)")
	if err = fs.Parse(args); err != nil {
		return "", 0, err
	}
	if fs.NArg() > 0 {
		return "", 0, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	validUntil, err = parseValidUntil(opts.validUntil, opts.ttl, time.Now(), false)
	if err != nil {
		return "", 0, err
	}
	return opts.configPath, validUntil, nil
}

func runCohortDrop(ctx context.Context, defaultConf string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cohort drop", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath string
	fs.StringVar(&configPath, "c", defaultConf, "path to coordinator config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	a, sg, err := bootstrapStore(ctx, configPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = a.Close(ctx)
	}()

	if err = sg.CohortDrop(ctx); err != nil {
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
		if opts.validUntil != "" || opts.ttl != 0 {
			return nil, errors.New("cannot combine --clear with --valid-until or --ttl")
		}
		return nil, nil
	}
	validUntil, err := parseValidUntil(opts.validUntil, opts.ttl, now, true)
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

func parseValidUntil(validUntilFlag string, ttlFlag time.Duration, now time.Time, allowClear bool) (uint64, error) {
	if validUntilFlag != "" && ttlFlag != 0 {
		return 0, errors.New("cannot combine --valid-until and --ttl")
	}
	if validUntilFlag == "" && ttlFlag == 0 {
		if allowClear {
			return 0, errors.New("either --valid-until, --ttl, or --clear is required")
		}
		return 0, errors.New("either --valid-until or --ttl is required")
	}
	if ttlFlag != 0 {
		if ttlFlag <= 0 {
			return 0, errors.New("--ttl must be > 0")
		}
		ts := now.Add(ttlFlag).Unix()
		if ts <= 0 {
			return 0, errors.New("computed --ttl expiration must be > 0")
		}
		return uint64(ts), nil
	}
	if v, err := strconv.ParseUint(validUntilFlag, 10, 64); err == nil {
		if v == 0 {
			return 0, errors.New("--valid-until must be > 0")
		}
		return v, nil
	}
	if tm, err := time.Parse(time.RFC3339Nano, validUntilFlag); err == nil {
		if tm.Unix() <= 0 {
			return 0, errors.New("--valid-until timestamp must be after unix epoch")
		}
		return uint64(tm.Unix()), nil
	}
	return 0, fmt.Errorf("invalid --valid-until %q: expected unix seconds or RFC3339 timestamp", validUntilFlag)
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
