package adminrpc

import (
	"bufio"
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeYuca records the last setYucaConfig.
type fakeYuca struct {
	info    YucaInfo
	enable  *bool
	builder int
	url     string
	err     error
}

func (f *fakeYuca) YucaConfig() YucaInfo { return f.info }

func (f *fakeYuca) SetYucaConfig(enable *bool, builder int, url string) (YucaInfo, error) {
	f.enable, f.builder, f.url = enable, builder, url
	if f.err != nil {
		return YucaInfo{}, f.err
	}
	if enable != nil {
		f.info.Enabled = *enable
	}
	return f.info, nil
}

func startYucaNode(t *testing.T, service YucaService) (*Client, string) {
	t.Helper()
	n := startTestNode(t)
	n.server.Close()
	server, err := Listen(SocketPath(n.ledger), n.service, YucaHandler{Service: service})
	require.NoError(t, err)
	t.Cleanup(func() { server.Close() })
	client, err := Dial(n.ledger)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	return client, n.ledger
}

func TestYucaConfigCalls(t *testing.T) {
	active := 0
	tpu := "10.0.0.1:8009"
	service := &fakeYuca{info: YucaInfo{
		Enabled:       true,
		Builders:      []YucaBuilderInfo{{URL: "builder:9000", Addr: "10.0.0.1:9000", State: "healthy"}},
		Active:        &active,
		TPU:           &tpu,
		BundleStreams: 2,
	}}
	client, _ := startYucaNode(t, service)

	got, err := client.GetYucaConfig()
	require.NoError(t, err)
	assert.Equal(t, service.info, got)
	assert.Equal(t, "enabled=true\nurl0=builder:9000\naddr0=10.0.0.1:9000\nstate0=healthy\nstandby0=false\n"+
		"active=0\ntpu=10.0.0.1:8009\ntpu_forwards=unknown\nbundle_streams=2\n", got.String())

	off, one, url := false, 1, "127.0.0.2:9000"
	got, err = client.SetYucaConfig(&off, &one, &url)
	require.NoError(t, err)
	assert.False(t, got.Enabled)
	require.NotNil(t, service.enable)
	assert.False(t, *service.enable)
	assert.Equal(t, 1, service.builder)
	assert.Equal(t, url, service.url)

	// The builder defaults to the primary.
	_, err = client.SetYucaConfig(nil, nil, &url)
	require.NoError(t, err)
	assert.Nil(t, service.enable)
	assert.Equal(t, 0, service.builder)

	for _, tc := range []struct {
		enable  *bool
		builder *int
		url     *string
		want    string
	}{
		{nil, nil, nil, "nothing to change"},
		{&off, &one, nil, "a builder needs its url"},
	} {
		_, err = client.SetYucaConfig(tc.enable, tc.builder, tc.url)
		var rpcErr *Error
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, CodeInvalidParams, rpcErr.Code)
		assert.Equal(t, tc.want, rpcErr.Message)
	}

	// The service's refusal is the caller's.
	service.err = errors.New("builders a and b are the same builder")
	_, err = client.SetYucaConfig(nil, &one, &url)
	var rpcErr *Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, CodeInvalidParams, rpcErr.Code)
	assert.Equal(t, "builders a and b are the same builder", rpcErr.Message)
}

func TestYucaConfigParams(t *testing.T) {
	_, ledger := startYucaNode(t, &fakeYuca{})
	conn, err := net.Dial("unix", SocketPath(ledger))
	require.NoError(t, err)
	defer conn.Close()
	reader := bufio.NewReader(conn)
	for line, want := range map[string]string{
		`{"jsonrpc":"2.0","id":1,"method":"setYucaConfig","params":[true]}`:                     `"result":{"enabled":true`,
		`{"jsonrpc":"2.0","id":1,"method":"setYucaConfig","params":[null,2,"a:1"]}`:             `builder must be 0 or 1`,
		`{"jsonrpc":"2.0","id":1,"method":"setYucaConfig","params":[null,null,""]}`:             `the url is empty`,
		`{"jsonrpc":"2.0","id":1,"method":"setYucaConfig","params":["yes"]}`:                    `enable must be a boolean`,
		`{"jsonrpc":"2.0","id":1,"method":"setYucaConfig","params":[null,null,null,1]}`:         `expected [enable, builder, url]`,
		`{"jsonrpc":"2.0","id":1,"method":"getYucaConfig","params":[]}`:                         `"result":{"enabled":`,
		`{"jsonrpc":"2.0","id":1,"method":"setIdentity","params":["/nonexistent",false,false]}`: `Failed to read identity keypair`,
	} {
		assert.Contains(t, rawCall(t, conn, reader, line), want, line)
	}
}

func TestYucaNotRunning(t *testing.T) {
	client, _ := startYucaNode(t, nil)
	_, err := client.GetYucaConfig()
	var rpcErr *Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, CodeInvalidParams, rpcErr.Code)
	assert.Contains(t, rpcErr.Message, "Yuca is not running")
}
