package jito

import (
	"context"
	"crypto/ed25519"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	authpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/auth"
	blockenginepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/blockengine"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	packetpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/packet"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	tpupacket "github.com/Overclock-Validator/mithril/pkg/tpu/packet"
	"github.com/gagliardetto/solana-go"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// mockBlockEngine is a Jito Block Engine on an in-memory listener: the auth
// handshake, then bundles, packets and fee info, each Block Engine call
// refused without the access token.
type mockBlockEngine struct {
	authpb.UnimplementedAuthServiceServer
	blockenginepb.UnimplementedBlockEngineValidatorServer

	bundles    chan *blockenginepb.SubscribeBundlesResponse
	packets    chan *blockenginepb.SubscribePacketsResponse
	endBundles chan error
	bundleSubs atomic.Int32
	packetSubs atomic.Int32
	tokens     atomic.Int32

	mu      sync.Mutex
	fee     *blockenginepb.BlockBuilderFeeInfoResponse
	feeErr  error
	feeCall int
}

func newMockBlockEngine(t *testing.T) (*mockBlockEngine, func(ctx context.Context, addr string) (net.Conn, error)) {
	t.Helper()
	m := &mockBlockEngine{
		bundles:    make(chan *blockenginepb.SubscribeBundlesResponse, 16),
		packets:    make(chan *blockenginepb.SubscribePacketsResponse, 16),
		endBundles: make(chan error, 1),
		fee:        &blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{5}.String(), Commission: 5},
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	authpb.RegisterAuthServiceServer(srv, m)
	blockenginepb.RegisterBlockEngineValidatorServer(srv, m)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return m, func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
}

const mockChallenge = "challenge"

func (m *mockBlockEngine) GenerateAuthChallenge(_ context.Context, req *authpb.GenerateAuthChallengeRequest) (*authpb.GenerateAuthChallengeResponse, error) {
	if req.GetRole() != authpb.Role_VALIDATOR || len(req.GetPubkey()) != ed25519.PublicKeySize {
		return nil, status.Error(codes.InvalidArgument, "bad challenge request")
	}
	return &authpb.GenerateAuthChallengeResponse{Challenge: mockChallenge}, nil
}

func (m *mockBlockEngine) GenerateAuthTokens(_ context.Context, req *authpb.GenerateAuthTokensRequest) (*authpb.GenerateAuthTokensResponse, error) {
	want := solana.PublicKeyFromBytes(req.GetClientPubkey()).String() + "-" + mockChallenge
	if req.GetChallenge() != want || !ed25519.Verify(req.GetClientPubkey(), []byte(req.GetChallenge()), req.GetSignedChallenge()) {
		return nil, status.Error(codes.Unauthenticated, "bad signature")
	}
	m.tokens.Add(1)
	expires := timestamppb.New(time.Now().Add(time.Hour))
	return &authpb.GenerateAuthTokensResponse{
		AccessToken:  &authpb.Token{Value: "access", ExpiresAtUtc: expires},
		RefreshToken: &authpb.Token{Value: "refresh", ExpiresAtUtc: expires},
	}, nil
}

func authorized(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer access" {
		return status.Error(codes.Unauthenticated, "no access token")
	}
	return nil
}

func (m *mockBlockEngine) GetBlockBuilderFeeInfo(ctx context.Context, _ *blockenginepb.BlockBuilderFeeInfoRequest) (*blockenginepb.BlockBuilderFeeInfoResponse, error) {
	if err := authorized(ctx); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.feeCall++
	return m.fee, m.feeErr
}

func (m *mockBlockEngine) setFee(fee *blockenginepb.BlockBuilderFeeInfoResponse, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fee, m.feeErr = fee, err
}

func (m *mockBlockEngine) feeCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.feeCall
}

func (m *mockBlockEngine) SubscribeBundles(_ *blockenginepb.SubscribeBundlesRequest, stream grpc.ServerStreamingServer[blockenginepb.SubscribeBundlesResponse]) error {
	if err := authorized(stream.Context()); err != nil {
		return err
	}
	m.bundleSubs.Add(1)
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case err := <-m.endBundles:
			return err
		case msg := <-m.bundles:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (m *mockBlockEngine) SubscribePackets(_ *blockenginepb.SubscribePacketsRequest, stream grpc.ServerStreamingServer[blockenginepb.SubscribePacketsResponse]) error {
	if err := authorized(stream.Context()); err != nil {
		return err
	}
	m.packetSubs.Add(1)
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case msg := <-m.packets:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

// recordingSink is the TPU, taking packets while open.
type recordingSink struct {
	mu      sync.Mutex
	packets [][]byte
	full    bool
}

func (r *recordingSink) Submit(wire []byte, src tpupacket.Source) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.full || src != tpupacket.SourceBlockEngine {
		return false
	}
	r.packets = append(r.packets, wire)
	return true
}

func (r *recordingSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.packets)
}

func testHolder(t *testing.T) *identity.Holder {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	holder, err := identity.NewHolder(key)
	require.NoError(t, err)
	return holder
}

func counterValue(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue()
}

type session struct {
	be      *BlockEngine
	sink    *recordingSink
	mu      sync.Mutex
	bundles []*bundlepb.BundleUuid
}

func (s *session) received() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.bundles)
}

// startSession runs a Block Engine session against the mock until the test
// ends.
func startSession(t *testing.T, dial func(context.Context, string) (net.Conn, error), tee chan<- *bundlepb.BundleUuid, feeEvery time.Duration) *session {
	t.Helper()
	s := &session{sink: &recordingSink{}}
	s.be = NewBlockEngine(BlockEngineConfig{
		Endpoint: harmonic.Endpoint{Target: "bufnet"},
		Identity: testHolder(t),
		Packets:  s.sink,
		Bundles: func(b []*bundlepb.BundleUuid) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.bundles = append(s.bundles, b...)
		},
		Tee:             tee,
		FeeInfoInterval: feeEvery,
		MaxBackoff:      20 * time.Millisecond,
		Dialer:          dial,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.be.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return s
}

func TestBlockEngineSession(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, nil, time.Hour)
	require.Eventually(t, s.be.Healthy, 3*time.Second, time.Millisecond)
	fee, ok := s.be.FeeInfo()
	require.True(t, ok)
	assert.Equal(t, harmonic.FeeInfo{Pubkey: solana.PublicKey{5}, Commission: 5}, fee)

	mock.bundles <- &blockenginepb.SubscribeBundlesResponse{Bundles: []*bundlepb.BundleUuid{{Uuid: "a"}, {Uuid: "b"}}}
	require.Eventually(t, func() bool { return s.received() == 2 }, time.Second, time.Millisecond)

	mock.packets <- &blockenginepb.SubscribePacketsResponse{Batch: &packetpb.PacketBatch{Packets: []*packetpb.Packet{
		{Data: []byte{1, 2, 3}}, {Data: nil}, {Data: make([]byte, tpupacket.DataSize+1)},
	}}}
	require.Eventually(t, func() bool { return s.sink.count() == 1 }, time.Second, time.Millisecond)
}

func TestBlockEngineFeeInfoRefreshKeepsTheLastGoodValue(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, nil, 10*time.Millisecond)
	require.Eventually(t, s.be.Healthy, 3*time.Second, time.Millisecond)

	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{6}.String(), Commission: 7}, nil)
	require.Eventually(t, func() bool {
		fee, _ := s.be.FeeInfo()
		return fee.Pubkey == solana.PublicKey{6}
	}, time.Second, time.Millisecond)

	// A bad answer, or a failed call, keeps the session and the value.
	calls := mock.feeCalls()
	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: "not a key"}, nil)
	require.Eventually(t, func() bool { return mock.feeCalls() > calls+2 }, time.Second, time.Millisecond)
	mock.setFee(nil, status.Error(codes.Unavailable, "down"))
	calls = mock.feeCalls()
	require.Eventually(t, func() bool { return mock.feeCalls() > calls+2 }, time.Second, time.Millisecond)
	fee, ok := s.be.FeeInfo()
	assert.True(t, ok)
	assert.Equal(t, harmonic.FeeInfo{Pubkey: solana.PublicKey{6}, Commission: 7}, fee)
	assert.Equal(t, int32(1), mock.bundleSubs.Load(), "the session went on")
}

// The tee never holds up the bundle stream: a full tee drops the copy,
// counted, and the bundle stage still gets the bundle.
func TestBlockEngineTeeNeverBlocks(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	tee := make(chan *bundlepb.BundleUuid, 1)
	s := startSession(t, dial, tee, time.Hour)
	require.Eventually(t, s.be.Healthy, 3*time.Second, time.Millisecond)
	dropped := counterValue(metrics.teeDropped)
	mock.bundles <- &blockenginepb.SubscribeBundlesResponse{Bundles: []*bundlepb.BundleUuid{{Uuid: "a"}, {Uuid: "b"}, {Uuid: "c"}}}
	require.Eventually(t, func() bool { return s.received() == 3 }, time.Second, time.Millisecond)
	assert.Equal(t, dropped+2, counterValue(metrics.teeDropped))
	assert.Equal(t, "a", (<-tee).GetUuid())
}

// A session whose stream ends is redone after a backoff; the fee info stays.
func TestBlockEngineReconnects(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, nil, time.Hour)
	require.Eventually(t, s.be.Healthy, 3*time.Second, time.Millisecond)
	mock.setFee(nil, status.Error(codes.Unavailable, "down"))
	mock.endBundles <- status.Error(codes.Unavailable, "restart")
	require.Eventually(t, func() bool { return mock.bundleSubs.Load() == 2 }, 3*time.Second, time.Millisecond)
	require.Eventually(t, s.be.Healthy, time.Second, time.Millisecond)
	assert.Equal(t, int32(2), mock.tokens.Load(), "authenticated again")
	_, ok := s.be.FeeInfo()
	assert.True(t, ok, "the last fee info outlives the session")
}

// Without a block builder yet, a failed fee info call redoes the session
// after the backoff instead of waiting for the 10-minute refresh.
func TestBlockEngineRetriesTheFirstFeeInfo(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	mock.setFee(nil, status.Error(codes.Unavailable, "warming up"))
	s := startSession(t, dial, nil, time.Hour)
	require.Eventually(t, func() bool { return mock.feeCalls() >= 1 }, 3*time.Second, time.Millisecond)
	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{6}.String(), Commission: 7}, nil)
	require.Eventually(t, func() bool {
		_, ok := s.be.FeeInfo()
		return ok
	}, 2*time.Second, time.Millisecond)
}
