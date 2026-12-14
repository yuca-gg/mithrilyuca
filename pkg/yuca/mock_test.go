package yuca

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apipb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/api"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// builderHeartbeat is how often the mock builder sends a BuilderHeartBeat.
const builderHeartbeat = time.Second

// mockBuilder is a Yuca builder on a loopback port. It hands out challenges,
// checks the proof that opens each scheduler stream, then sends a
// BuilderHeartBeat at once and every builderHeartbeat, as the real one does.
type mockBuilder struct {
	apipb.UnimplementedYucaApiServer
	addr string

	standby atomic.Bool
	// silent: no heartbeats on new streams.
	silent atomic.Bool
	// refuse: every proof is refused.
	refuse atomic.Bool
	// badChallenge: challenges are not 46 bytes.
	badChallenge atomic.Bool
	// hangChallenge, hangConfig: those calls never answer.
	hangChallenge atomic.Bool
	hangConfig    atomic.Bool
	// holdBundles: the bundle streams read nothing.
	holdBundles atomic.Bool

	mu         sync.Mutex
	config     *typespb.YucaConfig
	challenges []time.Time
	configs    []time.Time
	issued     map[string]bool
	streams    chan *mockStream
	// proofs are the proofs of the scheduler streams, in order; a bundle
	// stream must open with one of a stream still open.
	proofs     []*typespb.AuthProof
	liveProofs map[*typespb.AuthProof]bool
	// bundleMsgs are the bundle streams' messages, each with the index of its
	// stream, in the order the streams opened.
	bundleMsgs    []bundleMsg
	bundleStreams int
	// endBundleStream, if not -1, is the bundle stream to end with its ack.
	endBundleStream int
}

type bundleMsg struct {
	stream int
	msg    *apipb.ForwardBundlesMessage
}

// mockStream is one scheduler stream the builder took the proof of.
type mockStream struct {
	pubkey solana.PublicKey
	recv   chan *apipb.SchedulerMessageV0
	// results keeps the results the test read past, by seq_id.
	results map[uint32]*typespb.AtomicTxnBatchResult
	send    chan *apipb.SchedulerResponseV0
	// end closes the stream from the builder's side.
	end context.CancelFunc
}

func newMockBuilder(t *testing.T) *mockBuilder {
	t.Helper()
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	m := &mockBuilder{
		addr:            lis.Addr().String(),
		issued:          make(map[string]bool),
		streams:         make(chan *mockStream, 16),
		liveProofs:      make(map[*typespb.AuthProof]bool),
		endBundleStream: -1,
		config: &typespb.YucaConfig{
			TpuSock:    &typespb.Socket{Ip: "127.0.0.1", Port: uint32(port)},
			TpuFwdSock: &typespb.Socket{Ip: "127.0.0.1", Port: uint32(port + 1)},
			ShredSocks: []*typespb.Socket{{Ip: "127.0.0.1", Port: uint32(port + 2)}},
		},
	}
	srv := grpc.NewServer()
	apipb.RegisterYucaApiServer(srv, m)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return m
}

func (m *mockBuilder) builder() Builder {
	return Builder{URL: m.addr, Addr: netip.MustParseAddrPort(m.addr)}
}

func (m *mockBuilder) setConfig(cfg *typespb.YucaConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.config = cfg
}

func (m *mockBuilder) challengeTimes() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.challenges...)
}

func (m *mockBuilder) configTimes() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.configs...)
}

func (m *mockBuilder) GetAuthChallenge(ctx context.Context, _ *apipb.AuthChallengeRequest) (*apipb.AuthChallengeResponse, error) {
	m.mu.Lock()
	m.challenges = append(m.challenges, time.Now())
	n := len(m.challenges)
	m.mu.Unlock()
	if m.hangChallenge.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	challenge := fmt.Sprintf("challenge-%08d-0000-4000-8000-000000000000", n)
	if m.badChallenge.Load() {
		challenge = "challenge-short"
	}
	m.mu.Lock()
	m.issued[challenge] = true
	m.mu.Unlock()
	return &apipb.AuthChallengeResponse{ChallengeToSign: challenge}, nil
}

func (m *mockBuilder) GetBuilderConfig(ctx context.Context, _ *apipb.ConfigRequest) (*apipb.ConfigResponse, error) {
	m.mu.Lock()
	m.configs = append(m.configs, time.Now())
	cfg := m.config
	m.mu.Unlock()
	if m.hangConfig.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &apipb.ConfigResponse{YucaConfig: cfg}, nil
}

func (m *mockBuilder) InitSchedulerStream(stream grpc.BidiStreamingServer[apipb.SchedulerMessage, apipb.SchedulerResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	proof := first.GetV0().GetAuthProof()
	pubkey, err := m.checkProof(proof)
	if err != nil {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	m.mu.Lock()
	m.proofs = append(m.proofs, proof)
	m.liveProofs[proof] = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.liveProofs, proof)
		m.mu.Unlock()
	}()
	ctx, end := context.WithCancel(stream.Context())
	defer end()
	s := &mockStream{
		pubkey:  pubkey,
		results: make(map[uint32]*typespb.AtomicTxnBatchResult),
		recv:    make(chan *apipb.SchedulerMessageV0, 4096),
		send:    make(chan *apipb.SchedulerResponseV0, 64),
		end:     end,
	}
	m.streams <- s
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				end()
				return
			}
			s.recv <- msg.GetV0()
		}
	}()
	silent := m.silent.Load()
	heartbeat := time.NewTicker(builderHeartbeat)
	defer heartbeat.Stop()
	sendHeartbeat := func() error {
		return stream.Send(&apipb.SchedulerResponse{VersionedMsg: &apipb.SchedulerResponse_V0{V0: &apipb.SchedulerResponseV0{
			Resp: &apipb.SchedulerResponseV0_HeartBeat{HeartBeat: &typespb.BuilderHeartBeat{Standby: m.standby.Load()}},
		}}})
	}
	if !silent {
		if err := sendHeartbeat(); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeat.C:
			if silent {
				continue
			}
			if err := sendHeartbeat(); err != nil {
				return err
			}
		case msg := <-s.send:
			if err := stream.Send(&apipb.SchedulerResponse{VersionedMsg: &apipb.SchedulerResponse_V0{V0: msg}}); err != nil {
				return err
			}
		}
	}
}

// ForwardBundles takes a bundle stream that opens with the proof of a
// scheduler stream still open, and records its messages. It ends the stream
// with its ack when the test asks.
func (m *mockBuilder) ForwardBundles(stream grpc.ClientStreamingServer[apipb.ForwardBundlesMessage, apipb.ForwardBundlesAck]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	m.mu.Lock()
	live := false
	for proof := range m.liveProofs {
		live = live || proto.Equal(proof, first.GetAuthProof())
	}
	index := m.bundleStreams
	if live {
		m.bundleStreams++
		m.bundleMsgs = append(m.bundleMsgs, bundleMsg{stream: index, msg: first})
	}
	m.mu.Unlock()
	if !live {
		return status.Error(codes.PermissionDenied, "no scheduler stream with this proof")
	}
	msgs := make(chan *apipb.ForwardBundlesMessage)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			// A held message counts once the builder reads again.
			for m.holdBundles.Load() && stream.Context().Err() == nil {
				time.Sleep(time.Millisecond)
			}
			select {
			case msgs <- msg:
			case <-stream.Context().Done():
				return
			}
		}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	var received uint64
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case msg := <-msgs:
			received++
			m.mu.Lock()
			m.bundleMsgs = append(m.bundleMsgs, bundleMsg{stream: index, msg: msg})
			m.mu.Unlock()
		case <-ticker.C:
			m.mu.Lock()
			end := m.endBundleStream == index
			if end {
				m.endBundleStream = -1
			}
			m.mu.Unlock()
			if end {
				return stream.SendAndClose(&apipb.ForwardBundlesAck{BundlesReceived: received})
			}
		}
	}
}

// bundleMessages returns the bundle streams' messages so far.
func (m *mockBuilder) bundleMessages() []bundleMsg {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]bundleMsg(nil), m.bundleMsgs...)
}

// forwarded returns the bundles the builder got, in order.
func (m *mockBuilder) forwarded() []*typespb.ForwardedBundle {
	var out []*typespb.ForwardedBundle
	for _, b := range m.bundleMessages() {
		if fb := b.msg.GetForwardedBundle(); fb != nil {
			out = append(out, fb)
		}
	}
	return out
}

func (m *mockBuilder) checkProof(proof *typespb.AuthProof) (solana.PublicKey, error) {
	if proof == nil || m.refuse.Load() {
		return solana.PublicKey{}, fmt.Errorf("proof refused")
	}
	m.mu.Lock()
	issued := m.issued[proof.GetChallengeToSign()]
	delete(m.issued, proof.GetChallengeToSign())
	m.mu.Unlock()
	if !issued {
		return solana.PublicKey{}, fmt.Errorf("unknown challenge")
	}
	pubkey, err := solana.PublicKeyFromBase58(proof.GetValidatorPubkey())
	if err != nil {
		return solana.PublicKey{}, err
	}
	sig, err := solana.SignatureFromBase58(proof.GetSignature())
	if err != nil {
		return solana.PublicKey{}, err
	}
	payload := []byte(authLabel + proof.GetChallengeToSign())
	if !ed25519.Verify(pubkey.Bytes(), payload, sig[:]) {
		return solana.PublicKey{}, fmt.Errorf("bad signature")
	}
	return pubkey, nil
}

// nextStream waits for the next stream the builder took the proof of.
func (m *mockBuilder) nextStream(t *testing.T, within time.Duration) *mockStream {
	t.Helper()
	select {
	case s := <-m.streams:
		return s
	case <-time.After(within):
		t.Fatalf("no scheduler stream within %s", within)
		return nil
	}
}

// ping sends a Ping.
func (s *mockStream) ping(id uint32) {
	s.send <- &apipb.SchedulerResponseV0{Resp: &apipb.SchedulerResponseV0_Ping{Ping: &typespb.Ping{Id: id}}}
}

// heartbeat sends a BuilderHeartBeat now.
func (s *mockStream) heartbeat(standby bool) {
	s.send <- &apipb.SchedulerResponseV0{Resp: &apipb.SchedulerResponseV0_HeartBeat{HeartBeat: &typespb.BuilderHeartBeat{Standby: standby}}}
}

// sendBatches sends one message of batches.
func (s *mockStream) sendBatches(batches ...*typespb.AtomicTxnBatch) {
	s.send <- &apipb.SchedulerResponseV0{Resp: &apipb.SchedulerResponseV0_MultipleAtomicTxnBatch{
		MultipleAtomicTxnBatch: &typespb.MultipleAtomicTxnBatch{Batches: batches},
	}}
}

// next returns the next message the validator sent that match accepts.
func (s *mockStream) next(t *testing.T, within time.Duration, match func(*apipb.SchedulerMessageV0) bool) *apipb.SchedulerMessageV0 {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case msg := <-s.recv:
			s.keepResults(t, msg)
			if match(msg) {
				return msg
			}
		case <-deadline:
			t.Fatalf("no matching message within %s", within)
			return nil
		}
	}
}

// keepResults records the results msg carries.
func (s *mockStream) keepResults(t *testing.T, msg *apipb.SchedulerMessageV0) {
	for _, r := range msg.GetMultipleAtomicTxnBatchResult().GetResults() {
		if _, dup := s.results[r.GetSeqId()]; dup {
			t.Errorf("batch %d answered twice", r.GetSeqId())
		}
		s.results[r.GetSeqId()] = r
	}
}

// result waits for the result of seqID.
func (s *mockStream) result(t *testing.T, seqID uint32, within time.Duration) *typespb.AtomicTxnBatchResult {
	t.Helper()
	deadline := time.After(within)
	for {
		if r, ok := s.results[seqID]; ok {
			return r
		}
		select {
		case msg := <-s.recv:
			s.keepResults(t, msg)
		case <-deadline:
			t.Fatalf("no result for batch %d within %s", seqID, within)
			return nil
		}
	}
}

// noResult checks no result for seqID comes within d.
func (s *mockStream) noResult(t *testing.T, seqID uint32, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for {
		if r, ok := s.results[seqID]; ok {
			t.Fatalf("batch %d answered: %v", seqID, r)
		}
		select {
		case msg := <-s.recv:
			s.keepResults(t, msg)
		case <-deadline:
			return
		}
	}
}

func isHeartbeat(msg *apipb.SchedulerMessageV0) bool   { return msg.GetHeartBeat() != nil }
func isLeaderState(msg *apipb.SchedulerMessageV0) bool { return msg.GetLeaderState() != nil }
