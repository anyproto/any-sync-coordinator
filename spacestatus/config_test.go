package spacestatus

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestConfigGetDeletionPeriod(t *testing.T) {
	for _, tc := range []struct {
		name string
		yml  string
		want time.Duration
	}{
		{"days", "deletionPeriodDays: 30", 30 * 24 * time.Hour},
		{"duration overrides days", "deletionPeriodDays: 30\ndeletionPeriod: 1h", time.Hour},
		{"duration alone", "deletionPeriod: 90m", 90 * time.Minute},
		{"unset", "runSeconds: 20", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c Config
			require.NoError(t, yaml.Unmarshal([]byte(tc.yml), &c))
			assert.Equal(t, tc.want, c.GetDeletionPeriod())
		})
	}
}
