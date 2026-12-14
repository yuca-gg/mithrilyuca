package yuca

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	packetpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/packet"
	"github.com/gagliardetto/solana-go"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// withBundles feeds the client Block Engine bundles from the returned
// channel, over streams ForwardBundles streams.
func withBundles(streams int) (harnessOption, chan *bundlepb.BundleUuid) {
	ch := make(chan *bundlepb.BundleUuid, BundleTeeCapacity)
	return func(c *Client) {
		c.cfg.Bundles = ch
		c.bundleStreams = streams
	}, ch
}

// beBundle is a Block Engine bundle of n packets of size bytes, the i-th
// filled with byte i+1.
func beBundle(n, size int) *bundlepb.BundleUuid {
	b := &bundlepb.Bundle{}
	for i := range n {
		b.Packets = append(b.Packets, &packetpb.Packet{Data: bytes.Repeat([]byte{byte(i + 1)}, size)})
	}
	return &bundlepb.BundleUuid{Bundle: b, Uuid: "test"}
}

// value reads a counter.
func value(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue() + m.GetGauge().GetValue()
}

func TestForwardedBundle(t *testing.T) {
	fee := harmonic.FeeInfo{Pubkey: solana.PublicKey{9}, Commission: 5}
	fb, ok := forwardedBundle(beBundle(2, 16), 7, fee)
	require.True(t, ok)
	assert.Equal(t, uint64(7), fb.GetBundleId())
	assert.Equal(t, uint32(5), fb.GetCommission())
	assert.Equal(t, fee.Pubkey.String(), fb.GetCommissionPubkey())
	require.Len(t, fb.GetPackets(), 2)
	p := fb.GetPackets()[1]
	assert.Equal(t, bytes.Repeat([]byte{2}, 16), p.GetData())
	assert.Equal(t, uint64(16), p.GetMeta().GetSize())
	assert.True(t, p.GetMeta().GetFlags().GetRevertOnError())
	assert.False(t, p.GetMeta().GetFlags().GetSimpleVoteTx())

	// No block builder: the default key, as AgaveYuca sends.
	fb, ok = forwardedBundle(beBundle(1, 16), 0, harmonic.FeeInfo{})
	require.True(t, ok)
	assert.Equal(t, "11111111111111111111111111111111", fb.GetCommissionPubkey())

	v1 := func(size int) *bundlepb.BundleUuid {
		b := beBundle(1, size)
		b.Bundle.Packets[0].Data[0] = 0x81
		return b
	}
	discarded := beBundle(1, 16)
	discarded.Bundle.Packets[0].Meta = &packetpb.Meta{Flags: &packetpb.PacketFlags{Discard: true}}
	for name, tc := range map[string]struct {
		b  *bundlepb.BundleUuid
		ok bool
	}{
		"no packet":        {beBundle(0, 16), false},
		"five packets":     {beBundle(5, 16), true},
		"six packets":      {beBundle(6, 16), false},
		"empty packet":     {beBundle(1, 0), false},
		"discarded":        {discarded, false},
		"legacy 1232":      {beBundle(1, 1232), true},
		"legacy 1233":      {beBundle(1, 1233), false},
		"v1 4096":          {v1(4096), true},
		"v1 4097":          {v1(4097), false},
		"no bundle at all": {&bundlepb.BundleUuid{}, false},
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := forwardedBundle(tc.b, 0, fee)
			assert.Equal(t, tc.ok, ok)
		})
	}
}

// bundleStreamsOpened waits for n bundle streams and checks each opened with
// the proof of the scheduler stream.
func bundleStreamsOpened(t *testing.T, builder *mockBuilder, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(builder.bundleMessages()) >= n }, 3*time.Second, time.Millisecond, "bundle streams")
	builder.mu.Lock()
	proof := builder.proofs[len(builder.proofs)-1]
	builder.mu.Unlock()
	for _, m := range builder.bundleMessages()[:n] {
		assert.True(t, proto.Equal(proof, m.msg.GetAuthProof()), "stream %d opened with %v", m.stream, m.msg)
	}
}

func TestBundlesTeeToTheActiveBuilder(t *testing.T) {
	builder := newMockBuilder(t)
	opt, bundles := withBundles(1)
	h := startClient(t, builder, opt)
	builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	bundleStreamsOpened(t, builder, 1)

	bundles <- beBundle(2, 16)
	// Malformed: over 5 packets, or none.
	bundles <- beBundle(6, 16)
	bundles <- beBundle(0, 16)
	bundles <- beBundle(1, 16)
	require.Eventually(t, func() bool { return len(builder.forwarded()) == 2 }, 2*time.Second, time.Millisecond)
	got := builder.forwarded()
	assert.Len(t, got[0].GetPackets(), 2)
	assert.Len(t, got[1].GetPackets(), 1)
	assert.Greater(t, got[1].GetBundleId(), got[0].GetBundleId())
	fee, _ := h.jito.FeeInfo()
	assert.Equal(t, uint32(fee.Commission), got[0].GetCommission())
	assert.Equal(t, fee.Pubkey.String(), got[0].GetCommissionPubkey())

	// No active builder: dropped.
	dropped := value(metrics.bundleDropped.WithLabelValues("no_session"))
	builder.standby.Store(true)
	require.Eventually(t, func() bool { return h.c.active.Load() == nil }, 3*time.Second, time.Millisecond)
	bundles <- beBundle(1, 16)
	require.Eventually(t, func() bool {
		return value(metrics.bundleDropped.WithLabelValues("no_session")) == dropped+1
	}, time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Len(t, builder.forwarded(), 2)
}

// A Block Engine burst while the builder reads nothing waits in the client,
// none dropped, and reaches the builder in order once it reads again.
func TestBundleBurstWaitsForTheBuilderWindow(t *testing.T) {
	builder := newMockBuilder(t)
	opt, bundles := withBundles(1)
	h := startClient(t, builder, opt)
	builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	bundleStreamsOpened(t, builder, 1)

	builder.holdBundles.Store(true)
	time.Sleep(20 * time.Millisecond)
	const burst = 200
	dropped := value(metrics.bundleDropped.WithLabelValues("queue_full"))
	for range burst {
		bundles <- beBundle(3, 700)
	}
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, 0, len(builder.forwarded()))

	builder.holdBundles.Store(false)
	require.Eventually(t, func() bool { return len(builder.forwarded()) == burst }, 3*time.Second, time.Millisecond)
	for i, b := range builder.forwarded() {
		assert.Equal(t, uint64(i), b.GetBundleId())
	}
	assert.Equal(t, dropped, value(metrics.bundleDropped.WithLabelValues("queue_full")))
}

// bundleOnItsStream sends a bundle and waits for the builder to get it: the
// stream it came on.
func bundleOnItsStream(t *testing.T, builder *mockBuilder, bundles chan<- *bundlepb.BundleUuid) int {
	t.Helper()
	before := len(builder.forwarded())
	bundles <- beBundle(1, 16)
	require.Eventually(t, func() bool { return len(builder.forwarded()) == before+1 }, 2*time.Second, time.Millisecond)
	var streams []int
	for _, m := range builder.bundleMessages() {
		if m.msg.GetForwardedBundle() != nil {
			streams = append(streams, m.stream)
		}
	}
	return streams[before]
}

func TestBundleStreamsRoundRobinAndReopened(t *testing.T) {
	const streams = MaxBundleStreams
	builder := newMockBuilder(t)
	opt, bundles := withBundles(streams)
	h := startClient(t, builder, opt)
	builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	bundleStreamsOpened(t, builder, streams)
	// The client learns of each stream as it opens.
	time.Sleep(20 * time.Millisecond)

	// Round robin: each stream in turn, the same turn again.
	var turn []int
	for range 2 * streams {
		turn = append(turn, bundleOnItsStream(t, builder, bundles))
	}
	first := slices.Sorted(slices.Values(turn[:streams]))
	assert.Equal(t, []int{0, 1, 2, 3}, first, "%v", turn)
	assert.Equal(t, turn[:streams], turn[streams:], "%v", turn)

	// The builder ends one: it opens again with the proof a second later.
	ended := turn[0]
	builder.mu.Lock()
	builder.endBundleStream = ended
	builder.mu.Unlock()
	endedAt := time.Now()
	time.Sleep(100 * time.Millisecond)
	// Until then the bundles go round the other streams.
	turn = turn[:0]
	for range streams {
		turn = append(turn, bundleOnItsStream(t, builder, bundles))
	}
	assert.NotContains(t, turn, ended)
	require.Eventually(t, func() bool {
		builder.mu.Lock()
		defer builder.mu.Unlock()
		return builder.bundleStreams == streams+1
	}, 3*time.Second, time.Millisecond)
	assert.GreaterOrEqual(t, time.Since(endedAt), 900*time.Millisecond)
	bundleStreamsOpened(t, builder, 1)
	time.Sleep(50 * time.Millisecond)
	turn = turn[:0]
	for range streams {
		turn = append(turn, bundleOnItsStream(t, builder, bundles))
	}
	var open []int
	for s := range streams + 1 {
		if s != ended {
			open = append(open, s)
		}
	}
	assert.Equal(t, open, slices.Sorted(slices.Values(turn)))
	// None lost on the way.
	for i, b := range builder.forwarded() {
		assert.Equal(t, uint64(i), b.GetBundleId())
	}
	assert.Len(t, builder.forwarded(), 4*streams)
}

// No builder takes the block until the Block Engine reports the block builder
// the tip crank names: the slot under way stays this validator's.
func TestNoBlockBuilderNoTakeover(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	h.jito.setFee(nil)
	s := builder.nextStream(t, 3*time.Second)
	require.Eventually(t, func() bool { return len(builder.configTimes()) > 0 }, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	assert.Nil(t, h.c.active.Load())
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	h.startSlot(42, env, time.Second)
	assert.True(t, env.Bank.TPUAllowed())
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	assert.Equal(t, "OUTSIDE_LEADER_SLOT", schedulingErr(t, s.result(t, 1, 2*time.Second)).String())
	assert.Equal(t, 0, h.jito.count("own"))

	// The Block Engine reports one: the builder becomes active, and takes the
	// block once this validator's slot is over.
	h.jito.setFee(&harmonic.FeeInfo{Pubkey: solana.PublicKey{3}, Commission: 5})
	h.waitActive(t)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, 0, h.jito.count("own"), "the slot under way stays this validator's")
	h.c.SlotEnding(42)
	require.Eventually(t, func() bool { return h.jito.count("own") == 1 }, time.Second, time.Millisecond)
	next := gatedBank(t)
	h.startSlot(43, next, time.Second)
	assert.False(t, next.Bank.TPUAllowed())
	assert.Equal(t, uint64(43), s.next(t, time.Second, isLeaderState).GetLeaderState().GetSlot())
}
