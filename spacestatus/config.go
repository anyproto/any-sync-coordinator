package spacestatus

import "time"

type Config struct {
	RunSeconds         int `yaml:"runSeconds"`
	DeletionPeriodDays int `yaml:"deletionPeriodDays"`
	// DeletionPeriod, when set (e.g. "1h"), takes precedence over
	// DeletionPeriodDays: test networks use it to complete a deletion
	// within one session.
	DeletionPeriod time.Duration `yaml:"deletionPeriod"`
	SpaceLimit     int           `yaml:"spaceLimit"`
}

// GetDeletionPeriod returns how long a deletion stays pending before the
// deleter acts on it.
func (c Config) GetDeletionPeriod() time.Duration {
	if c.DeletionPeriod > 0 {
		return c.DeletionPeriod
	}
	return time.Duration(c.DeletionPeriodDays*24) * time.Hour
}
