package yuca

import (
	"crypto/ed25519"
	"net/netip"
	"strconv"
	"testing"
	"time"

	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The two-builder tests are not parallel: they read the switch counters,
// which only they move, before the parallel tests run.

// activeIndex is the index of the active builder, -1 for none.
func (h *clientHarness) activeIndex() int {
	if a := h.c.active.Load(); a != nil {
		return a.index
	}
	return -1
}

func (h *clientHarness) waitIndex(t *testing.T, want int) {
	t.Helper()
	require.Eventually(t, func() bool { return h.activeIndex() == want }, 3*time.Second, time.Millisecond, "active builder %d", want)
}

// setStandby has builder say standby, at once on s.
func setStandby(builder *mockBuilder, s *mockStream, standby bool) {
	builder.standby.Store(standby)
	s.heartbeat(standby)
}

// waitStatus waits for the published status to show builder index in state
// with standby.
func (h *clientHarness) waitStatus(t *testing.T, index int, state string, standby bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		info := h.c.YucaConfig()
		return len(info.Builders) > index && info.Builders[index].State == state && info.Builders[index].Standby == standby
	}, 3*time.Second, time.Millisecond, "builder %d %s, standby=%t", index, state, standby)
}

func (m *mockBuilder) proofCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.proofs)
}

// twoBuilders starts a client with a primary, active, and a secondary on
// standby, both healthy.
func twoBuilders(t *testing.T, opts ...harnessOption) (h *clientHarness, primary, secondary *mockBuilder, ps, ss *mockStream) {
	t.Helper()
	primary, secondary = newMockBuilder(t), newMockBuilder(t)
	secondary.standby.Store(true)
	h = startClient(t, primary, append([]harnessOption{withSecondary(secondary)}, opts...)...)
	ps, ss = primary.nextStream(t, 3*time.Second), secondary.nextStream(t, 3*time.Second)
	h.waitIndex(t, 0)
	h.waitStatus(t, 0, "healthy", false)
	h.waitStatus(t, 1, "healthy", true)
	return h, primary, secondary, ps, ss
}

func quicPort(b *mockBuilder) int { return int(b.config.GetTpuSock().GetPort()) + 6 }

func TestTwoBuildersStandbySwitchBothActiveAndDeath(t *testing.T) {
	switches, both := value(metrics.activeSwitch), value(metrics.bothActive)
	h, primary, secondary, ps, ss := twoBuilders(t)
	info := h.c.YucaConfig()
	require.NotNil(t, info.Active)
	assert.Equal(t, 0, *info.Active)
	require.Eventually(t, func() bool { return h.jito.count("own") == 1 }, time.Second, time.Millisecond)

	// Both build: the primary does, counted once.
	setStandby(secondary, ss, false)
	h.waitStatus(t, 1, "healthy", false)
	assert.Equal(t, 0, h.activeIndex())
	assert.Equal(t, both+1, value(metrics.bothActive))

	// The primary goes standby, the secondary builds: its TPU and, in the
	// next slot, its shreds and leader state. The block stays with the
	// builders: no release on the way.
	mark := len(h.jito.log())
	setStandby(primary, ps, true)
	h.waitIndex(t, 1)
	require.Eventually(t, func() bool {
		quic := h.gossip.last().QUIC
		return quic != nil && quic.Port == quicPort(secondary)
	}, time.Second, time.Millisecond, "gossip advertises the secondary's TPU")
	env := gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	assert.False(t, env.Bank.TPUAllowed())
	require.Len(t, h.shreds.get(42), 1)
	assert.Equal(t, int(secondary.config.GetTpuSock().GetPort())+2, h.shreds.get(42)[0].Port)
	assert.Equal(t, uint64(42), ss.next(t, time.Second, isLeaderState).GetLeaderState().GetSlot())
	h.c.SlotEnding(42)
	log, _ := h.jito.since(mark)
	assert.NotContains(t, log, "release")

	// The primary builds again.
	setStandby(primary, ps, false)
	h.waitIndex(t, 0)

	// Both standby: none, the block is this validator's.
	setStandby(secondary, ss, true)
	h.waitStatus(t, 1, "healthy", true)
	setStandby(primary, ps, true)
	h.waitIndex(t, -1)
	require.Eventually(t, func() bool { _, ok := h.jito.since(mark, "release"); return ok }, time.Second, time.Millisecond)

	// The primary builds and dies: the secondary takes over at once, then
	// the primary is back.
	setStandby(primary, ps, false)
	h.waitIndex(t, 0)
	setStandby(secondary, ss, false)
	h.waitStatus(t, 1, "healthy", false)
	ps.end()
	h.waitIndex(t, 1)
	primary.nextStream(t, 3*time.Second)
	h.waitIndex(t, 0)

	// Switches: to the secondary, back, to the secondary at the death, back.
	// Both building: four episodes.
	assert.Equal(t, switches+4, value(metrics.activeSwitch))
	assert.Equal(t, both+4, value(metrics.bothActive))
	assert.Equal(t, 2, primary.proofCount())
	assert.Equal(t, 1, secondary.proofCount(), "the secondary never closed")
}

// A switch mid-slot hands the slot under way back to this validator, as a
// loss does: the batches of the builder before that have not started never
// run and are not answered, the one running finishes and is answered on its
// own connection, and the new builder builds from the next slot.
func TestSwitchMidSlotHandsTheSlotBack(t *testing.T) {
	entered, release, hold := gateWorkers(t)
	h, primary, secondary, ps, ss := twoBuilders(t, withWorkers(1), withBeforeExecute(hold))
	setStandby(secondary, ss, false)
	h.waitStatus(t, 1, "healthy", false)
	env := gatedBank(t)
	keys := funded(t, env, 4, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	ps.sendBatches(
		atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)),
		atomicBatch(2, 42, true, transfer(t, keys[1], 1_000_000)),
		atomicBatch(3, 43, true, transfer(t, keys[2], 1_000_000)),
	)
	<-entered

	setStandby(primary, ps, true)
	h.waitIndex(t, 1)
	time.Sleep(20 * time.Millisecond)
	assert.False(t, env.Bank.TPUAllowed(), "a batch still executes")
	assert.Empty(t, h.shreds.get(42))

	// The slot under way is not the secondary's.
	ss.sendBatches(atomicBatch(10, 42, true, transfer(t, keys[3], 1_000_000)))
	assert.Equal(t, typespb.SchedulingError_CONTAINER_FULL, schedulingErr(t, ss.result(t, 10, 2*time.Second)))

	release()
	r := ps.result(t, 1, 2*time.Second)
	assert.NotNil(t, r.GetCommitted(), "the running batch finishes: %v", r)
	assert.Eventually(t, env.Bank.TPUAllowed, time.Second, time.Millisecond)
	ps.noResult(t, 2, 100*time.Millisecond)
	ps.noResult(t, 3, 0)
	ss.noResult(t, 1, 0)

	// The next slot is the secondary's.
	h.c.SlotEnding(42)
	next := gatedBank(t)
	h.startSlot(43, next, 5*time.Second)
	assert.False(t, next.Bank.TPUAllowed())
	assert.Equal(t, uint64(43), ss.next(t, time.Second, isLeaderState).GetLeaderState().GetSlot())
}

func TestBundlesTeeToTheActiveBuilderOfTwo(t *testing.T) {
	opt, bundles := withBundles(1)
	h, primary, secondary, ps, ss := twoBuilders(t, opt)
	bundleStreamsOpened(t, primary, 1)
	bundleStreamsOpened(t, secondary, 1)
	// The client learns of each stream as it opens.
	time.Sleep(20 * time.Millisecond)

	bundles <- beBundle(2, 16)
	require.Eventually(t, func() bool { return len(primary.forwarded()) == 1 }, 2*time.Second, time.Millisecond)

	setStandby(secondary, ss, false)
	h.waitStatus(t, 1, "healthy", false)
	setStandby(primary, ps, true)
	h.waitIndex(t, 1)
	bundles <- beBundle(1, 16)
	require.Eventually(t, func() bool { return len(secondary.forwarded()) == 1 }, 2*time.Second, time.Millisecond)
	assert.Len(t, primary.forwarded(), 1)
}

func TestIdentitySwitchRedoesBothSessions(t *testing.T) {
	h, primary, secondary, _, _ := twoBuilders(t)
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	switched := time.Now()
	_, err = h.identity.Swap(key)
	require.NoError(t, err)
	want := solana.PublicKeyFromBytes(key.Public().(ed25519.PublicKey))
	for _, builder := range []*mockBuilder{primary, secondary} {
		assert.Equal(t, want, builder.nextStream(t, 2*time.Second).pubkey)
	}
	assert.Less(t, time.Since(switched), 400*time.Millisecond, "reconnected without waiting the backoff")
	h.waitIndex(t, 0)
}

func TestAdminReconnectDisableEnableAndAddSecondary(t *testing.T) {
	primary := newMockBuilder(t)
	h := startClient(t, primary)
	primary.nextStream(t, 3*time.Second)
	h.waitActive(t)

	// The same address again reconnects, without the backoff.
	_, err := h.c.SetYucaConfig(nil, 0, primary.addr)
	require.NoError(t, err)
	primary.nextStream(t, 300*time.Millisecond)
	h.waitActive(t)
	assert.Equal(t, 2, primary.proofCount())

	// Disabled mid-slot: the slot under way and gossip are this validator's
	// at once, with no grace, and nothing connects.
	env := gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	assert.False(t, env.Bank.TPUAllowed())
	off := false
	info, err := h.c.SetYucaConfig(&off, 0, "")
	require.NoError(t, err)
	assert.False(t, info.Enabled)
	require.Eventually(t, env.Bank.TPUAllowed, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return h.gossip.last().QUIC == localTPU.QUIC }, time.Second, time.Millisecond)
	h.waitStatus(t, 0, "disconnected", false)
	assert.Nil(t, h.c.YucaConfig().Active)
	time.Sleep(time.Second)
	assert.Equal(t, 2, primary.proofCount())

	on := true
	_, err = h.c.SetYucaConfig(&on, 0, "")
	require.NoError(t, err)
	primary.nextStream(t, 300*time.Millisecond)
	h.waitActive(t)

	// The secondary: refused as the primary by another name or out of
	// range, added at run time otherwise.
	port := netip.MustParseAddrPort(primary.addr).Port()
	_, err = h.c.SetYucaConfig(nil, 1, "localhost:"+strconv.Itoa(int(port)))
	assert.ErrorContains(t, err, "same builder")
	secondary := newMockBuilder(t)
	_, err = h.c.SetYucaConfig(nil, 2, secondary.addr)
	assert.ErrorContains(t, err, "out of range")
	_, err = h.c.SetYucaConfig(nil, 1, "http://"+secondary.addr)
	assert.Error(t, err)
	secondary.standby.Store(true)
	info, err = h.c.SetYucaConfig(nil, 1, secondary.addr)
	require.NoError(t, err)
	require.Len(t, info.Builders, 2)
	assert.Equal(t, secondary.addr, info.Builders[1].Addr)
	secondary.nextStream(t, 3*time.Second)
	h.waitStatus(t, 1, "healthy", true)
	assert.Equal(t, 0, h.activeIndex())
}

func TestStopWhileAuthenticatingCountsTheDisconnect(t *testing.T) {
	primary := newMockBuilder(t)
	primary.hangChallenge.Store(true)
	connects, disconnects := metrics.connect.WithLabelValues("primary"), metrics.disconnect.WithLabelValues("primary")
	open := value(connects) - value(disconnects)
	h := startClient(t, primary)
	h.waitStatus(t, 0, "authenticating", false)

	off := false
	_, err := h.c.SetYucaConfig(&off, 0, "")
	require.NoError(t, err)
	h.waitStatus(t, 0, "disconnected", false)
	require.Eventually(t, func() bool { return value(connects)-value(disconnects) == open }, time.Second, time.Millisecond,
		"every connection counted is counted closed")
}
