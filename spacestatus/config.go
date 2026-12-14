package spacestatus

import "time"

// DefaultSpacesCollName is the default MongoDB collection name for space status documents.
const DefaultSpacesCollName = collName

// Config configures the space status service and background deletion sweep.
type Config struct {
	CollName           string `yaml:"collName"`
	RunSeconds         int    `yaml:"runSeconds"`
	DeletionPeriodDays int    `yaml:"deletionPeriodDays"`
	// DeletionPeriod, when set (e.g. "1h"), takes precedence over
	// DeletionPeriodDays: test networks use it to complete a deletion
	// within one session.
	DeletionPeriod time.Duration `yaml:"deletionPeriod"`
	SpaceLimit     int           `yaml:"spaceLimit"`
}

// GetCollName returns the MongoDB collection name for spaces, defaulting to "spaces".
func (c Config) GetCollName() string {
	if c.CollName == "" {
		return DefaultSpacesCollName
	}
	return c.CollName
}

// GetDeletionPeriod returns how long a deletion stays pending before the
// deleter acts on it.
func (c Config) GetDeletionPeriod() time.Duration {
	if c.DeletionPeriod > 0 {
		return c.DeletionPeriod
	}
	return time.Duration(c.DeletionPeriodDays*24) * time.Hour
}
