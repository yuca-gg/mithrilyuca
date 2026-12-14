package node

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loadYuca loads a [yuca] section of the given keys, whose values are TOML
// literals, under the given flag values.
func loadYuca(t *testing.T, values map[string]string, flagValues map[string]string) (yucaSettings, error) {
	t.Helper()
	var toml strings.Builder
	toml.WriteString("[yuca]\n")
	for key, value := range values {
		fmt.Fprintf(&toml, "%s = %s\n", key, value)
	}
	viper.Reset()
	t.Cleanup(viper.Reset)
	config.ApplyDefaults(viper.GetViper())
	viper.SetConfigType("toml")
	require.NoError(t, viper.ReadConfig(strings.NewReader(toml.String())))
	flags := pflag.NewFlagSet("run", pflag.ContinueOnError)
	registerYucaFlags(flags)
	for name, value := range flagValues {
		require.NoError(t, flags.Set(name, value))
	}
	return loadYucaSettings(flagsThenConfig(flags))
}

func TestYucaDisabledByDefault(t *testing.T) {
	s, err := loadYuca(t, map[string]string{"builder": `"not an address"`}, nil)
	require.NoError(t, err)
	assert.False(t, s.enabled)
}

func TestYucaEnabled(t *testing.T) {
	s, err := loadYuca(t, map[string]string{"enabled": "true", "builder": `"127.0.0.1:9000"`}, nil)
	require.NoError(t, err)
	require.Len(t, s.builders, 1)
	assert.Equal(t, netip.MustParseAddrPort("127.0.0.1:9000"), s.builders[0].Addr)
	assert.Equal(t, 8, s.workers)
	assert.Equal(t, 1, s.bundleStreams)
}

func TestYucaFlagsOverrideConfig(t *testing.T) {
	s, err := loadYuca(t, map[string]string{"builder": `"127.0.0.1:9000"`, "secondary_builder": `"127.0.0.3:9000"`},
		map[string]string{"yuca-enabled": "true", "yuca-builder": "127.0.0.2:9100", "yuca-secondary-builder": "127.0.0.4:9100",
			"yuca-num-workers": "3", "yuca-bundle-streams": "4"})
	require.NoError(t, err)
	assert.True(t, s.enabled)
	require.Len(t, s.builders, 2)
	assert.Equal(t, netip.MustParseAddrPort("127.0.0.2:9100"), s.builders[0].Addr)
	assert.Equal(t, netip.MustParseAddrPort("127.0.0.4:9100"), s.builders[1].Addr)
	assert.Equal(t, 3, s.workers)
	assert.Equal(t, 4, s.bundleStreams)
}

func TestYucaSecondaryBuilder(t *testing.T) {
	s, err := loadYuca(t, map[string]string{"enabled": "true", "builder": `"127.0.0.1:9000"`, "secondary_builder": `"127.0.0.1:9001"`}, nil)
	require.NoError(t, err)
	require.Len(t, s.builders, 2)
	assert.Equal(t, "127.0.0.1:9000", s.builders[0].URL)
	assert.Equal(t, "127.0.0.1:9001", s.builders[1].URL)
}

func TestYucaRejectsInvalidSettings(t *testing.T) {
	for name, values := range map[string]map[string]string{
		"no builder":       {},
		"url":              {"builder": `"http://127.0.0.1:9000"`},
		"no port":          {"builder": `"127.0.0.1"`},
		"port 0":           {"builder": `"127.0.0.1:0"`},
		"unspecified":      {"builder": `"0.0.0.0:9000"`},
		"multicast":        {"builder": `"224.0.0.1:9000"`},
		"broadcast":        {"builder": `"255.255.255.255:9000"`},
		"ipv6":             {"builder": `"[::1]:9000"`},
		"no workers":       {"builder": `"127.0.0.1:9000"`, "num_workers": "0"},
		"too many workers": {"builder": `"127.0.0.1:9000"`, "num_workers": "65"},
		"no bundle stream": {"builder": `"127.0.0.1:9000"`, "bundle_streams": "0"},
		"five streams":     {"builder": `"127.0.0.1:9000"`, "bundle_streams": "5"},
		"secondary url":    {"builder": `"127.0.0.1:9000"`, "secondary_builder": `"http://127.0.0.2:9000"`},
		"same builder":     {"builder": `"127.0.0.1:9000"`, "secondary_builder": `"127.0.0.1:9000"`},
		"same, by name":    {"builder": `"127.0.0.1:9000"`, "secondary_builder": `"localhost:9000"`},
		"only secondary":   {"secondary_builder": `"127.0.0.1:9000"`},
	} {
		t.Run(name, func(t *testing.T) {
			values["enabled"] = "true"
			_, err := loadYuca(t, values, nil)
			assert.Error(t, err)
		})
	}
}
