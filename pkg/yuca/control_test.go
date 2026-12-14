package yuca

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustBuilder(t *testing.T, url string) Builder {
	t.Helper()
	b, err := ParseBuilder(url)
	require.NoError(t, err)
	return b
}

func TestParseBuilder(t *testing.T) {
	b := mustBuilder(t, " 127.0.0.1:9000 ")
	assert.Equal(t, Builder{URL: "127.0.0.1:9000", Addr: netip.MustParseAddrPort("127.0.0.1:9000")}, b)
	assert.Equal(t, netip.MustParseAddrPort("127.0.0.1:9000"), mustBuilder(t, "localhost:9000").Addr)
	for _, url := range []string{
		"", "127.0.0.1", ":9000", "127.0.0.1:", "127.0.0.1:x", "127.0.0.1:65536",
		"http://127.0.0.1:9000", "https://127.0.0.1:9000",
		"0.0.0.0:9000", "224.0.0.1:9000", "255.255.255.255:9000", "127.0.0.1:0", "[::1]:9000",
	} {
		_, err := ParseBuilder(url)
		assert.Error(t, err, url)
	}
}

func TestCheckBuilders(t *testing.T) {
	one, two := mustBuilder(t, "127.0.0.1:9000"), mustBuilder(t, "127.0.0.2:9000")
	assert.NoError(t, CheckBuilders([]Builder{one}))
	assert.NoError(t, CheckBuilders([]Builder{one, two}))
	// Another port is another builder.
	assert.NoError(t, CheckBuilders([]Builder{one, mustBuilder(t, "127.0.0.1:9001")}))
	assert.Error(t, CheckBuilders(nil))
	assert.Error(t, CheckBuilders([]Builder{one, two, mustBuilder(t, "127.0.0.3:9000")}))
	// By name, and by resolved address.
	assert.ErrorContains(t, CheckBuilders([]Builder{one, one}), "same builder")
	assert.ErrorContains(t, CheckBuilders([]Builder{mustBuilder(t, "localhost:9000"), one}), "same builder")
}

func TestControlUpdateAppliesAllOrNothing(t *testing.T) {
	ctl := control{enabled: true, builders: []Builder{mustBuilder(t, "127.0.0.1:9000")}, changed: make(chan struct{}, 1)}
	off := false

	// The other builder's address is refused, with the enable that came with
	// it; so is an index past the secondary.
	secondary := mustBuilder(t, "localhost:9000")
	_, err := ctl.update(&off, 1, &secondary)
	assert.ErrorContains(t, err, "same builder")
	assert.True(t, ctl.config().enabled)
	third := mustBuilder(t, "127.0.0.3:9000")
	_, err = ctl.update(nil, 2, &third)
	assert.ErrorContains(t, err, "out of range")
	assert.Equal(t, [MaxBuilders]uint64{}, ctl.config().updates)

	// Index 1 with one builder adds the secondary.
	secondary = mustBuilder(t, "127.0.0.2:9000")
	cfg, err := ctl.update(nil, 1, &secondary)
	require.NoError(t, err)
	assert.Equal(t, []Builder{mustBuilder(t, "127.0.0.1:9000"), secondary}, cfg.builders)
	select {
	case <-ctl.changed:
	default:
		t.Fatal("Run not woken")
	}

	// The primary onto itself is fine, and counts: its session reconnects.
	// Onto the secondary is not.
	same := mustBuilder(t, "127.0.0.1:9000")
	_, err = ctl.update(nil, 0, &same)
	require.NoError(t, err)
	_, err = ctl.update(nil, 0, &secondary)
	assert.Error(t, err)
	cfg, err = ctl.update(&off, 0, &third)
	require.NoError(t, err)
	assert.False(t, cfg.enabled)
	assert.Equal(t, third, cfg.builders[0])
	assert.Equal(t, [MaxBuilders]uint64{2, 1}, cfg.updates)
}
