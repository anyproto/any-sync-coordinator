package syncgrants

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/anyproto/any-sync/auth/authproto"
)

const (
	// ModeOpen issues full write grants to all authenticated accounts and disables write gating.
	ModeOpen = "open"
	// ModeGrants issues and evaluates stored per-account sync grants.
	ModeGrants = "grants"

	// SourcePP is the default payment processing grant source.
	SourcePP = "pp"
	// SourceAdmin is reserved for administrative coordinator CLI grant writes.
	SourceAdmin = "admin"
	// SourceTransition is reserved for transition cohort grant writes.
	SourceTransition = "transition"

	// PermSyncWrite is the YAML and CLI name for authproto.Permission_SyncWrite.
	PermSyncWrite = "syncWrite"
	// PermFileWrite is the YAML and CLI name for authproto.Permission_FileWrite.
	PermFileWrite = "fileWrite"

	defaultCollName         = "accountGrants"
	defaultCohortCollName   = "accountGrantsCohort"
	defaultMaxReceiptPeriod = 24 * time.Hour
	defaultEmptyRetryAfter  = 6 * time.Hour
	minEmptyRetryAfter      = 5 * time.Minute
	maxEmptyRetryAfter      = 24 * time.Hour
	defaultReceiptCacheTTL  = 30 * time.Second
	maxReceiptCacheTTL      = time.Minute
	defaultReceiptRate      = 1.0
	defaultReceiptBurst     = 10
	defaultLimiterTTL       = 2 * time.Minute
)

// Config configures the coordinator sync grants store and enforcement behavior.
type Config struct {
	DefaultGrant       *DefaultGrantConfig `yaml:"defaultGrant"`
	CollName           string              `yaml:"collName"`
	CohortCollName     string              `yaml:"cohortCollName"`
	Mode               string              `yaml:"mode"`
	Providers          []ProviderConfig    `yaml:"providers"`
	MaxReceiptPeriod   time.Duration       `yaml:"maxReceiptPeriod"`
	EmptyRetryAfter    time.Duration       `yaml:"emptyRetryAfter"`
	ReceiptCacheTTL    time.Duration       `yaml:"receiptCacheTTL"`
	ReceiptRate        float64             `yaml:"receiptRate"`
	ReceiptBurst       int                 `yaml:"receiptBurst"`
	MaxSignConcurrency int                 `yaml:"maxSignConcurrency"`
	Enforced           bool                `yaml:"enforced"`
}

// EffectiveCollName returns the MongoDB collection name for stored account grants.
func (c Config) EffectiveCollName() string {
	if c.CollName == "" {
		return defaultCollName
	}
	return c.CollName
}

// EffectiveCohortCollName returns the MongoDB collection name for the frozen transition cohort.
func (c Config) EffectiveCohortCollName() string {
	if c.CohortCollName == "" {
		return defaultCohortCollName
	}
	return c.CohortCollName
}

// EffectiveMode returns ModeOpen when Mode is empty or "open", and ModeGrants when "grants".
func (c Config) EffectiveMode() string {
	if c.Mode == "" || c.Mode == ModeOpen {
		return ModeOpen
	}
	return c.Mode
}

// EffectiveMaxReceiptPeriod returns the configured maximum receipt lifetime, defaulting to 24h.
func (c Config) EffectiveMaxReceiptPeriod() time.Duration {
	if c.MaxReceiptPeriod == 0 {
		return defaultMaxReceiptPeriod
	}
	return c.MaxReceiptPeriod
}

// EffectiveEmptyRetryAfter returns the empty-receipt retry delay clamped to [5m, 24h], defaulting to 6h.
func (c Config) EffectiveEmptyRetryAfter() time.Duration {
	if c.EmptyRetryAfter == 0 {
		return defaultEmptyRetryAfter
	}
	if c.EmptyRetryAfter < minEmptyRetryAfter {
		return minEmptyRetryAfter
	}
	if c.EmptyRetryAfter > maxEmptyRetryAfter {
		return maxEmptyRetryAfter
	}
	return c.EmptyRetryAfter
}

// EffectiveReceiptCacheTTL returns the per-account receipt cache TTL capped at 1m, defaulting to 30s.
func (c Config) EffectiveReceiptCacheTTL() time.Duration {
	if c.ReceiptCacheTTL == 0 {
		return defaultReceiptCacheTTL
	}
	if c.ReceiptCacheTTL > maxReceiptCacheTTL {
		return maxReceiptCacheTTL
	}
	return c.ReceiptCacheTTL
}

// EffectiveReceiptRate returns the per-account receipt request rate in tokens per second, defaulting to 1.0.
func (c Config) EffectiveReceiptRate() float64 {
	if c.ReceiptRate == 0 {
		return defaultReceiptRate
	}
	return c.ReceiptRate
}

// EffectiveReceiptBurst returns the per-account receipt request burst size, defaulting to 10.
func (c Config) EffectiveReceiptBurst() int {
	if c.ReceiptBurst == 0 {
		return defaultReceiptBurst
	}
	return c.ReceiptBurst
}

// EffectiveMaxSignConcurrency returns the maximum concurrent receipt signing operations.
func (c Config) EffectiveMaxSignConcurrency() int {
	if c.MaxSignConcurrency > 0 {
		return c.MaxSignConcurrency
	}
	return max(4, runtime.GOMAXPROCS(0)*2)
}

// Validate checks configuration values so invalid modes, reserved sources, or malformed defaults fail closed.
func (c Config) Validate() error {
	switch c.Mode {
	case "", ModeOpen, ModeGrants:
	default:
		return fmt.Errorf("invalid syncGrants.mode %q: expected %q or %q", c.Mode, ModeOpen, ModeGrants)
	}
	if c.MaxReceiptPeriod < 0 {
		return fmt.Errorf("invalid syncGrants.maxReceiptPeriod %v: must be >= 0", c.MaxReceiptPeriod)
	}
	if c.MaxReceiptPeriod > 0 && c.MaxReceiptPeriod < time.Second {
		return fmt.Errorf("invalid syncGrants.maxReceiptPeriod %v: must be >= 1s", c.MaxReceiptPeriod)
	}
	if c.EmptyRetryAfter < 0 {
		return fmt.Errorf("invalid syncGrants.emptyRetryAfter %v: must be >= 0", c.EmptyRetryAfter)
	}
	if c.ReceiptCacheTTL < 0 {
		return fmt.Errorf("invalid syncGrants.receiptCacheTTL %v: must be >= 0", c.ReceiptCacheTTL)
	}
	if c.ReceiptRate < 0 {
		return fmt.Errorf("invalid syncGrants.receiptRate %v: must be >= 0", c.ReceiptRate)
	}
	if c.ReceiptBurst < 0 {
		return fmt.Errorf("invalid syncGrants.receiptBurst %d: must be >= 0", c.ReceiptBurst)
	}
	if c.MaxSignConcurrency < 0 {
		return fmt.Errorf("invalid syncGrants.maxSignConcurrency %d: must be >= 0", c.MaxSignConcurrency)
	}
	if c.DefaultGrant != nil {
		if err := c.DefaultGrant.Validate(); err != nil {
			return err
		}
	}
	for i, p := range c.Providers {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("syncGrants.providers[%d]: %w", i, err)
		}
	}
	return nil
}

// DefaultGrantConfig configures an optional fallback grant when an account has no unexpired stored grants.
type DefaultGrantConfig struct {
	Perms       []string      `yaml:"perms"`
	Spaces      []string      `yaml:"spaces"`
	ValidUntil  uint64        `yaml:"validUntil"`
	ValidPeriod time.Duration `yaml:"validPeriod"`
	AllSpaces   bool          `yaml:"allSpaces"`
}

// Validate checks permission names, scope, and lifetime parameters of the fallback grant.
func (d DefaultGrantConfig) Validate() error {
	if _, err := ParsePermNames(d.Perms); err != nil {
		return fmt.Errorf("syncGrants.defaultGrant.perms: %w", err)
	}
	if d.AllSpaces && len(d.Spaces) > 0 {
		return fmt.Errorf("syncGrants.defaultGrant: cannot set both allSpaces and spaces")
	}
	if !d.AllSpaces {
		if len(d.Spaces) == 0 || slices.Contains(d.Spaces, "") {
			return fmt.Errorf("syncGrants.defaultGrant: requires allSpaces or non-empty spaces without empty ids")
		}
	}
	if d.ValidPeriod < 0 {
		return fmt.Errorf("syncGrants.defaultGrant.validPeriod %v: must be >= 0", d.ValidPeriod)
	}
	if d.ValidPeriod > 0 && d.ValidPeriod < time.Second {
		return fmt.Errorf("syncGrants.defaultGrant.validPeriod %v: must be >= 1s", d.ValidPeriod)
	}
	if d.ValidUntil == 0 && d.ValidPeriod == 0 {
		return fmt.Errorf("syncGrants.defaultGrant: requires validUntil or validPeriod")
	}
	return nil
}

// ToGrant builds an unexpired Grant at unix seconds now, or returns nil when expired.
func (d DefaultGrantConfig) ToGrant(now uint64) *authproto.Grant {
	var validUntil uint64
	switch {
	case d.ValidUntil > 0 && d.ValidPeriod > 0:
		validUntil = min(d.ValidUntil, now+uint64(d.ValidPeriod/time.Second))
	case d.ValidUntil > 0:
		validUntil = d.ValidUntil
	case d.ValidPeriod > 0:
		validUntil = now + uint64(d.ValidPeriod/time.Second)
	default:
		return nil
	}
	if validUntil <= now {
		return nil
	}
	perms, err := ParsePermNames(d.Perms)
	if err != nil {
		return nil
	}
	g := &authproto.Grant{
		Perms:      perms,
		ValidUntil: validUntil,
	}
	if d.AllSpaces {
		g.Scope = &authproto.Grant_AllSpaces{AllSpaces: true}
	} else {
		spaces := slices.Clone(d.Spaces)
		slices.Sort(spaces)
		spaces = slices.Compact(spaces)
		g.Scope = &authproto.Grant_Spaces{
			Spaces: &authproto.SpaceList{SpaceIds: spaces},
		}
	}
	return g
}

// ProviderConfig maps authorized peer IDs to the grant sources they may write over RPC.
type ProviderConfig struct {
	PeerIds []string `yaml:"peerIds"`
	Sources []string `yaml:"sources"`
}

// Validate checks that provider peer IDs and sources are non-empty and exclude reserved sources.
func (p ProviderConfig) Validate() error {
	if len(p.PeerIds) == 0 || slices.Contains(p.PeerIds, "") {
		return fmt.Errorf("peerIds must be non-empty")
	}
	if len(p.Sources) == 0 || slices.Contains(p.Sources, "") {
		return fmt.Errorf("sources must be non-empty")
	}
	if slices.ContainsFunc(p.Sources, IsReservedSource) {
		return fmt.Errorf("sources cannot include reserved source %q or %q", SourceAdmin, SourceTransition)
	}
	return nil
}

// IsReservedSource reports whether source is reserved exclusively for coordinator tools.
func IsReservedSource(source string) bool {
	return source == SourceAdmin || source == SourceTransition
}

// ParsePermNames parses permission strings (defaulting to syncWrite and fileWrite when empty) into canonical sorted permissions.
func ParsePermNames(names []string) ([]authproto.Permission, error) {
	if len(names) == 0 {
		return []authproto.Permission{
			authproto.Permission_SyncWrite,
			authproto.Permission_FileWrite,
		}, nil
	}
	perms := make([]authproto.Permission, 0, len(names))
	for _, raw := range names {
		name := strings.TrimSpace(raw)
		switch name {
		case PermSyncWrite:
			perms = append(perms, authproto.Permission_SyncWrite)
		case PermFileWrite:
			perms = append(perms, authproto.Permission_FileWrite)
		default:
			return nil, fmt.Errorf("unknown permission %q", raw)
		}
	}
	slices.Sort(perms)
	return slices.Compact(perms), nil
}
