package yucacmd

import (
	"bytes"
	"os"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/adminrpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type noIdentity struct{}

func (noIdentity) SetIdentity([]byte, bool, bool) error { return nil }

// fakeYuca records each setYucaConfig.
type fakeYuca struct {
	calls []string
	info  adminrpc.YucaInfo
}

func (f *fakeYuca) YucaConfig() adminrpc.YucaInfo { return f.info }

func (f *fakeYuca) SetYucaConfig(enable *bool, builder int, url string) (adminrpc.YucaInfo, error) {
	call := "enable=nil"
	if enable != nil {
		call = map[bool]string{true: "enable=true", false: "enable=false"}[*enable]
		f.info.Enabled = *enable
	}
	if url != "" {
		call += " builder=" + string(rune('0'+builder)) + " url=" + url
	}
	f.calls = append(f.calls, call)
	return f.info, nil
}

func startNode(t *testing.T) (string, *fakeYuca) {
	t.Helper()
	ledger, err := os.MkdirTemp("/tmp", "yucacmd") // short enough for sun_path on macOS
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(ledger) })
	service := &fakeYuca{info: adminrpc.YucaInfo{Enabled: true, BundleStreams: 1}}
	server, err := adminrpc.Listen(adminrpc.SocketPath(ledger), noIdentity{}, adminrpc.YucaHandler{Service: service})
	require.NoError(t, err)
	t.Cleanup(func() { server.Close() })
	return ledger, service
}

func run(args ...string) (string, error) {
	cmd := Command()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func TestYucaCommands(t *testing.T) {
	ledger, service := startNode(t)

	out, err := run("get-yuca-config", "--ledger", ledger)
	require.NoError(t, err)
	assert.Equal(t, "enabled=true\nactive=none\ntpu=unknown\ntpu_forwards=unknown\nbundle_streams=1\n", out)

	out, err = run("disable", "--ledger", ledger)
	require.NoError(t, err)
	assert.Contains(t, out, "enabled=false\n")
	_, err = run("enable", "--ledger", ledger)
	require.NoError(t, err)
	_, err = run("set-yuca-config", "--ledger", ledger, "--disable", "--builder", "1", "--url", "127.0.0.2:9000")
	require.NoError(t, err)
	_, err = run("set-yuca-config", "--ledger", ledger, "--url", "127.0.0.3:9000")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"enable=false",
		"enable=true",
		"enable=false builder=1 url=127.0.0.2:9000",
		"enable=nil builder=0 url=127.0.0.3:9000",
	}, service.calls)

	for _, args := range [][]string{
		{"set-yuca-config", "--ledger", ledger},
		{"set-yuca-config", "--ledger", ledger, "--builder", "1"},
		{"set-yuca-config", "--ledger", ledger, "--enable", "--disable"},
		{"set-yuca-config", "--ledger", ledger, "--builder", "2", "--url", "127.0.0.2:9000"},
		{"get-yuca-config"},
	} {
		_, err := run(args...)
		assert.Error(t, err, "%v", args)
	}
	assert.Len(t, service.calls, 4)
}
