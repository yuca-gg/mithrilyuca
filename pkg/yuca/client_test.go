package yuca

import (
	"context"
	"crypto/ed25519"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	apipb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/api"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeGossip records the TPU sockets gossip advertises.
type fakeGossip struct {
	mu      sync.Mutex
	sockets []gossip.TPUSockets
}

func (g *fakeGossip) SetTPUSockets(s gossip.TPUSockets) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sockets = append(g.sockets, s)
	return nil
}

func (g *fakeGossip) last() gossip.TPUSockets {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.sockets) == 0 {
		return gossip.TPUSockets{}
	}
	return g.sockets[len(g.sockets)-1]
}

// fakeShreds records the extra shred receivers.
type fakeShreds struct {
	mu        sync.Mutex
	receivers []*net.UDPAddr
	fromSlot  uint64
}

func (f *fakeShreds) SetExtraReceivers(r []*net.UDPAddr, fromSlot uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.receivers, f.fromSlot = r, fromSlot
}

// get returns the receivers that get slot's shreds.
func (f *fakeShreds) get(slot uint64) []*net.UDPAddr {
	f.mu.Lock()
	defer f.mu.Unlock()
	if slot < f.fromSlot {
		return nil
	}
	return f.receivers
}

var localTPU = gossip.TPUSockets{QUIC: &net.UDPAddr{IP: net.IPv4(10, 9, 9, 9), Port: 8009}}

type clientHarness struct {
	c        *Client
	builder  *mockBuilder
	identity *identity.Holder
	gossip   *fakeGossip
	shreds   *fakeShreds
	jito     *fakeJito
}

type harnessOption func(*Client)

func withWorkers(n int) harnessOption {
	return func(c *Client) {
		c.workers = n
		c.work = make(chan *bundleNode, n)
		c.done = make(chan *bundleNode, n)
	}
}

// withSecondary adds builder as the secondary.
func withSecondary(builder *mockBuilder) harnessOption {
	return func(c *Client) { c.control.builders = append(c.control.builders, builder.builder()) }
}

// withBeforeExecute runs fn on the worker before each batch executes.
func withBeforeExecute(fn func(seqID uint32)) harnessOption {
	return func(c *Client) { c.beforeExecute = fn }
}

// gateWorkers holds each batch's worker until release, or until the test
// ends so a failed test does not hang its client's shutdown. entered gets
// each held batch's seq_id.
func gateWorkers(t *testing.T) (entered chan uint32, release func(), hold func(seqID uint32)) {
	entered, released := make(chan uint32, 4), make(chan struct{})
	var once sync.Once
	return entered, func() { once.Do(func() { close(released) }) }, func(seqID uint32) {
		select {
		case entered <- seqID:
		case <-t.Context().Done():
		}
		select {
		case <-released:
		case <-t.Context().Done():
		}
	}
}

// startClient runs a client against builder until the test ends.
func startClient(t *testing.T, builder *mockBuilder, opts ...harnessOption) *clientHarness {
	t.Helper()
	h := &clientHarness{builder: builder, identity: testHolder(t), gossip: &fakeGossip{}, shreds: &fakeShreds{}, jito: newFakeJito()}
	h.c = NewClient(Config{
		Builders:    []Builder{builder.builder()},
		Identity:    h.identity,
		TxV1Enabled: func() bool { return false },
		Workers:     4,
		Gossip:      h.gossip,
		LocalTPU:    localTPU,
		Shreds:      h.shreds,
		Jito:        h.jito,
	})
	for _, opt := range opts {
		opt(h.c)
	}
	if j, ok := h.c.cfg.Jito.(*fakeJito); ok {
		h.jito = j
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.c.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return h
}

func (h *clientHarness) waitActive(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return h.c.active.Load() != nil }, 3*time.Second, time.Millisecond, "builder never active")
}

func gatedBank(t *testing.T) *blockprod.TestEnv {
	t.Helper()
	env := blockprod.NewTestEnv(blockprod.TestEnvConfig{TPUGated: true})
	t.Cleanup(env.Close)
	return env
}

// startSlot opens slot on env's bank for length.
func (h *clientHarness) startSlot(slot uint64, env *blockprod.TestEnv, length time.Duration) blockprod.LeaderSlotInfo {
	now := time.Now()
	info := blockprod.LeaderSlotInfo{
		Slot: slot, ParentSlot: slot - 1, ParentBlockID: solana.Hash{byte(slot)}, Bank: env.Bank,
		Start: now, End: now.Add(length), DrainDeadline: now.Add(length + 5*time.Millisecond),
	}
	h.c.SlotStarted(info)
	return info
}

// funded returns n fresh keys holding lamports in env.
func funded(t *testing.T, env *blockprod.TestEnv, n int, lamports uint64) []solana.PrivateKey {
	t.Helper()
	keys := make([]solana.PrivateKey, n)
	for i := range keys {
		key, err := solana.NewRandomPrivateKey()
		require.NoError(t, err)
		require.NoError(t, env.Fund(key.PublicKey(), lamports))
		keys[i] = key
	}
	return keys
}

// transfer is a signed transfer of lamports from one key to a fresh account.
func transfer(t *testing.T, from solana.PrivateKey, lamports uint64) []byte {
	t.Helper()
	to, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	tx, err := solana.NewTransaction([]solana.Instruction{
		system.NewTransferInstruction(lamports, from.PublicKey(), to.PublicKey()).Build(),
	}, txfixture.TestBlockhash(), solana.TransactionPayer(from.PublicKey()))
	require.NoError(t, err)
	_, err = tx.Sign(func(solana.PublicKey) *solana.PrivateKey { return &from })
	require.NoError(t, err)
	wire, err := tx.MarshalBinary()
	require.NoError(t, err)
	return wire
}

func atomicBatch(seqID uint32, maxSlot uint64, revert bool, txs ...[]byte) *typespb.AtomicTxnBatch {
	b := &typespb.AtomicTxnBatch{SeqId: seqID, MaxScheduleSlot: maxSlot}
	for _, tx := range txs {
		b.Packets = append(b.Packets, packet(tx, revert))
	}
	return b
}

func schedulingErr(t *testing.T, r *typespb.AtomicTxnBatchResult) typespb.SchedulingError {
	t.Helper()
	nc, ok := r.GetNotCommitted().GetReason().(*typespb.NotCommitted_SchedulingError)
	require.True(t, ok, "want a scheduling error, got %v", r)
	return nc.SchedulingError
}

func TestProofAcceptedAndBuilderTakesTheBlock(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	assert.Equal(t, h.identity.PublicKey(), s.pubkey)
	h.waitActive(t)

	port := builder.config.GetTpuSock().GetPort()
	require.Eventually(t, func() bool {
		quic := h.gossip.last().QUIC
		return quic != nil && quic.Port == int(port)+6
	}, time.Second, time.Millisecond, "gossip advertises the builder's TPU")

	env := gatedBank(t)
	h.startSlot(42, env, 400*time.Millisecond)
	assert.False(t, env.Bank.TPUAllowed(), "the builder's block")
	require.Len(t, h.shreds.get(42), 1)
	assert.Equal(t, int(port)+2, h.shreds.get(42)[0].Port)

	ls := s.next(t, time.Second, isLeaderState).GetLeaderState()
	assert.Equal(t, uint64(42), ls.GetSlot())
	assert.Equal(t, uint64(41), ls.GetParentSlot())
	parentID := solana.Hash{42}
	assert.Equal(t, parentID[:], ls.GetParentBlockId())
	assert.LessOrEqual(t, ls.GetSlotRemainingNs(), uint64(400*time.Millisecond))
	assert.Positive(t, ls.GetSlotCuBudgetRemaining())
}

func TestRefusedProofRetriesWithBackoff(t *testing.T) {
	t.Parallel()
	for name, refuse := range map[string]func(*mockBuilder){
		"proof refused": func(m *mockBuilder) { m.refuse.Store(true) },
		"bad challenge": func(m *mockBuilder) { m.badChallenge.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			builder := newMockBuilder(t)
			refuse(builder)
			startClient(t, builder)
			time.Sleep(2500 * time.Millisecond)
			n := len(builder.challengeTimes())
			assert.True(t, n >= 3 && n <= 8, "%d attempts in 2.5 s", n)
			assert.Empty(t, builder.streams)
		})
	}
}

func TestIdentitySwitchSkipsTheBackoff(t *testing.T) {
	builder := newMockBuilder(t)
	builder.refuse.Store(true)
	h := startClient(t, builder)
	// Three refusals put the backoff at its longest, 500 ms to 1 s.
	require.Eventually(t, func() bool { return len(builder.challengeTimes()) >= 3 }, 3*time.Second, time.Millisecond)
	builder.refuse.Store(false)
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	switched := time.Now()
	_, err = h.identity.Swap(key)
	require.NoError(t, err)
	// An attempt that started before the switch may still go through with
	// the old identity; the switch ends it at once.
	want := solana.PublicKeyFromBytes(key.Public().(ed25519.PublicKey))
	for s := builder.nextStream(t, 2*time.Second); s.pubkey != want; s = builder.nextStream(t, 2*time.Second) {
	}
	assert.Less(t, time.Since(switched), 400*time.Millisecond, "reconnected without waiting the backoff")
}

func TestPingGetsPong(t *testing.T) {
	builder := newMockBuilder(t)
	startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	s.ping(77)
	pong := s.next(t, time.Second, func(m *apipb.SchedulerMessageV0) bool { return m.GetPong() != nil })
	assert.Equal(t, uint32(77), pong.GetPong().GetId())
}

func TestHeartbeatAndConfigEveryFiveSeconds(t *testing.T) {
	t.Parallel()
	builder := newMockBuilder(t)
	startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	first := s.next(t, time.Second, isHeartbeat)
	firstAt := time.Now()
	second := s.next(t, 5500*time.Millisecond, isHeartbeat)
	gap := time.Since(firstAt)
	assert.True(t, gap > 4900*time.Millisecond && gap < 5100*time.Millisecond, "heartbeat gap %s", gap)
	assert.Greater(t, second.GetHeartBeat().GetTimeSentMicroseconds(), first.GetHeartBeat().GetTimeSentMicroseconds())

	require.Eventually(t, func() bool { return len(builder.configTimes()) >= 2 }, 200*time.Millisecond, time.Millisecond)
	configs := builder.configTimes()
	gap = configs[1].Sub(configs[0])
	assert.True(t, gap > 4900*time.Millisecond && gap < 5100*time.Millisecond, "config gap %s", gap)
}

func TestSilenceReconnects(t *testing.T) {
	t.Parallel()
	builder := newMockBuilder(t)
	builder.silent.Store(true)
	startClient(t, builder)
	builder.nextStream(t, 3*time.Second)
	require.Eventually(t, func() bool { return len(builder.challengeTimes()) >= 2 }, 8*time.Second, 10*time.Millisecond)
	times := builder.challengeTimes()
	assert.Greater(t, times[1].Sub(times[0]), 5800*time.Millisecond)
}

func TestLiveWithoutConfigIsNotActive(t *testing.T) {
	for name, cfg := range map[string]*typespb.YucaConfig{
		"no config": nil,
		"unusable TPU": {
			TpuSock:    &typespb.Socket{Ip: "0.0.0.0", Port: 8000},
			TpuFwdSock: &typespb.Socket{Ip: "127.0.0.1", Port: 8001},
		},
	} {
		t.Run(name, func(t *testing.T) {
			builder := newMockBuilder(t)
			builder.setConfig(cfg)
			h := startClient(t, builder)
			s := builder.nextStream(t, 3*time.Second)
			s.next(t, time.Second, isHeartbeat)
			require.Eventually(t, func() bool { return len(builder.configTimes()) > 0 }, time.Second, time.Millisecond)
			time.Sleep(100 * time.Millisecond)
			assert.Nil(t, h.c.active.Load())

			env := gatedBank(t)
			h.startSlot(42, env, 400*time.Millisecond)
			assert.True(t, env.Bank.TPUAllowed(), "a local block")
			assert.Empty(t, h.shreds.get(42))
			assert.Equal(t, localTPU, h.gossip.last())
		})
	}
}

func TestUnansweredCallsTimeOut(t *testing.T) {
	t.Parallel()
	for name, hang := range map[string]func(*mockBuilder){
		"config":    func(m *mockBuilder) { m.hangConfig.Store(true) },
		"challenge": func(m *mockBuilder) { m.hangChallenge.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			builder := newMockBuilder(t)
			hang(builder)
			startClient(t, builder)
			require.Eventually(t, func() bool { return len(builder.challengeTimes()) >= 2 }, 8*time.Second, 10*time.Millisecond)
			times := builder.challengeTimes()
			gap := times[1].Sub(times[0])
			assert.True(t, gap > 4900*time.Millisecond && gap < 5600*time.Millisecond, "reconnected after %s", gap)
		})
	}
}

func TestBatchRoundTrip(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 4, 1_000_000_000)
	h.startSlot(42, env, time.Second)

	s.sendBatches(
		atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000), transfer(t, keys[1], 1_000_000)),
		// The second transfer is more than the account holds: all or nothing.
		atomicBatch(2, 42, true, transfer(t, keys[2], 1_000_000), transfer(t, keys[2], 2_000_000_000)),
		// Not revert protected: it lands, failed, and pays its fee.
		atomicBatch(3, 42, false, transfer(t, keys[3], 2_000_000_000)),
		atomicBatch(4, 41, true, transfer(t, keys[0], 1_000_000)),
		atomicBatch(5, 42, true),
	)

	r := s.result(t, 1, 2*time.Second)
	results := r.GetCommitted().GetTransactionResults()
	require.Len(t, results, 2, "%v", r)
	for _, tx := range results {
		assert.True(t, tx.GetExecutionSuccess())
		assert.Positive(t, tx.GetCusConsumed())
		assert.Positive(t, tx.GetLoadedAccountsDataSize())
	}
	assert.Less(t, results[0].GetFeepayerBalanceLamports(), uint64(1_000_000_000-1_000_000))
	assert.Positive(t, r.GetLeaderResidenceUs())

	r = s.result(t, 2, 2*time.Second)
	txErr := r.GetNotCommitted().GetTransactionError()
	require.NotNil(t, txErr, "%v", r)
	assert.Equal(t, uint32(1), txErr.GetIndex())

	r = s.result(t, 3, 2*time.Second)
	results = r.GetCommitted().GetTransactionResults()
	require.Len(t, results, 1, "%v", r)
	assert.False(t, results[0].GetExecutionSuccess())
	assert.Less(t, results[0].GetFeepayerBalanceLamports(), uint64(1_000_000_000))
	assert.Greater(t, results[0].GetFeepayerBalanceLamports(), uint64(1_000_000_000-1_000_000))

	assert.Equal(t, typespb.SchedulingError_OUTSIDE_LEADER_SLOT, schedulingErr(t, s.result(t, 4, 2*time.Second)))
	r = s.result(t, 5, 2*time.Second)
	assert.Equal(t, typespb.DeserializationErrorReason_EMPTY, r.GetNotCommitted().GetDeserializationError().GetReason())
}

func TestOversizedMessageIsDroppedWhole(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	h.startSlot(42, env, time.Second)
	batches := make([]*typespb.AtomicTxnBatch, maxBatchesPerMessage+1)
	for i := range batches {
		batches[i] = atomicBatch(uint32(i+1), 42, true)
	}
	s.sendBatches(batches...)
	s.sendBatches(atomicBatch(100, 42, true))
	s.result(t, 100, 2*time.Second)
	s.noResult(t, 1, 50*time.Millisecond)
}

func TestClosedConnectionResultNeverReachesTheBuilder(t *testing.T) {
	entered, release, hold := gateWorkers(t)
	builder := newMockBuilder(t)
	h := startClient(t, builder, withBeforeExecute(hold))
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	<-entered

	s.end()
	next := builder.nextStream(t, 3*time.Second)
	release()
	next.noResult(t, 1, 300*time.Millisecond)
	assert.Eventually(t, func() bool { return h.c.pending.Load() == 0 }, time.Second, time.Millisecond)
}

func TestHandBackRetiresBatchesNotStarted(t *testing.T) {
	entered, release, hold := gateWorkers(t)
	builder := newMockBuilder(t)
	h := startClient(t, builder, withWorkers(1), withBeforeExecute(hold))
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 2, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)), atomicBatch(2, 42, true, transfer(t, keys[1], 1_000_000)))
	<-entered

	builder.standby.Store(true)
	require.Eventually(t, func() bool { return h.c.active.Load() == nil }, 2*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	assert.False(t, env.Bank.TPUAllowed(), "a batch still executes")
	assert.Empty(t, h.shreds.get(42))

	release()
	r := s.result(t, 1, 2*time.Second)
	assert.NotNil(t, r.GetCommitted(), "the running batch finishes: %v", r)
	assert.Eventually(t, env.Bank.TPUAllowed, time.Second, time.Millisecond)
	s.noResult(t, 2, 100*time.Millisecond)
}

func TestBatchWithNoActiveBuilderNeverRuns(t *testing.T) {
	builder := newMockBuilder(t)
	builder.standby.Store(true)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	require.Eventually(t, func() bool { return len(builder.configTimes()) > 0 }, time.Second, time.Millisecond)
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	h.startSlot(42, env, time.Second)
	assert.True(t, env.Bank.TPUAllowed())
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	assert.Equal(t, typespb.SchedulingError_OUTSIDE_LEADER_SLOT, schedulingErr(t, s.result(t, 1, 2*time.Second)))
}

func TestBuilderActiveMidSlotBuildsFromTheNextSlot(t *testing.T) {
	builder := newMockBuilder(t)
	builder.standby.Store(true)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	assert.True(t, env.Bank.TPUAllowed())

	builder.standby.Store(false)
	h.waitActive(t)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	assert.Equal(t, typespb.SchedulingError_CONTAINER_FULL, schedulingErr(t, s.result(t, 1, 2*time.Second)))
	s.noResult(t, 0, 20*time.Millisecond)
	require.Nil(t, s.drainLeaderStates(t), "no leader state for a local slot")

	h.c.SlotEnding(42)
	next := gatedBank(t)
	keys = funded(t, next, 1, 1_000_000_000)
	h.startSlot(43, next, time.Second)
	assert.False(t, next.Bank.TPUAllowed())
	s.sendBatches(atomicBatch(2, 43, true, transfer(t, keys[0], 1_000_000)))
	assert.NotNil(t, s.result(t, 2, 2*time.Second).GetCommitted())
}

func TestIdentitySwitchMidSlotHandsBack(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	require.False(t, env.Bank.TPUAllowed())
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	_, err = h.identity.Swap(key)
	require.NoError(t, err)
	assert.Eventually(t, env.Bank.TPUAllowed, time.Second, time.Millisecond, "the validator builds the rest")
	assert.Empty(t, h.shreds.get(42))
	builder.nextStream(t, 2*time.Second)
}

func TestDrainDeadlineAnswersQueuedBatches(t *testing.T) {
	entered, release, hold := gateWorkers(t)
	builder := newMockBuilder(t)
	h := startClient(t, builder, withWorkers(1), withBeforeExecute(hold))
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 2, 1_000_000_000)
	info := h.startSlot(42, env, 100*time.Millisecond)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)), atomicBatch(2, 42, true, transfer(t, keys[1], 1_000_000)))
	<-entered
	assert.True(t, h.c.HoldSlot(42), "admitted batches hold the slot")
	time.Sleep(time.Until(info.DrainDeadline) + 5*time.Millisecond)

	assert.Equal(t, typespb.SchedulingError_OUTSIDE_LEADER_SLOT, schedulingErr(t, s.result(t, 2, time.Second)))
	release()
	assert.Equal(t, typespb.SchedulingError_POH_TIMEOUT, schedulingErr(t, s.result(t, 1, time.Second)))
	assert.Eventually(t, func() bool { return !h.c.HoldSlot(42) }, time.Second, time.Millisecond)
}

func TestBatchForTheNextSlotWaitsForIt(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	s.noResult(t, 1, 50*time.Millisecond)
	h.startSlot(42, env, time.Second)
	assert.NotNil(t, s.result(t, 1, 2*time.Second).GetCommitted())

	// With no slot after it, a waiting batch is answered after waitLimit.
	h.c.SlotEnding(42)
	s.sendBatches(atomicBatch(2, 43, true, transfer(t, keys[0], 1_000_000)))
	start := time.Now()
	assert.Equal(t, typespb.SchedulingError_OUTSIDE_LEADER_SLOT, schedulingErr(t, s.result(t, 2, 2*time.Second)))
	assert.GreaterOrEqual(t, time.Since(start), waitLimit-50*time.Millisecond)
}

// drainLeaderStates returns the first leader state already received, if any.
func (s *mockStream) drainLeaderStates(t *testing.T) *typespb.LeaderState {
	for {
		select {
		case msg := <-s.recv:
			s.keepResults(t, msg)
			if ls := msg.GetLeaderState(); ls != nil {
				return ls
			}
		default:
			return nil
		}
	}
}

// The leader loop reads the active builder as the slot starts, while the
// client may be handing that builder's slots back: a slot that starts for a
// builder no longer active is handed back at once.
func TestSlotStartedForALostBuilderIsHandedBack(t *testing.T) {
	builder := newMockBuilder(t)
	builder.refuse.Store(true)
	h := startClient(t, builder)
	h.c.active.Store(&activeBuilder{conn: 999})
	env := gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	assert.Eventually(t, env.Bank.TPUAllowed, time.Second, time.Millisecond)
	assert.Eventually(t, func() bool { return len(h.shreds.get(42)) == 0 }, time.Second, time.Millisecond)
	assert.False(t, h.c.HoldSlot(42))
}

// A batch waiting for a later slot is not started either: losing the builder
// drops it unanswered.
func TestLosingTheBuilderRetiresWaitingBatches(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	s.noResult(t, 1, 50*time.Millisecond)
	builder.standby.Store(true)
	s.heartbeat(true)
	require.Eventually(t, func() bool { return h.c.active.Load() == nil }, 200*time.Millisecond, time.Millisecond)
	s.noResult(t, 1, waitLimit+200*time.Millisecond)
}

// Only the tip crank may load the tip payment program in a builder's block,
// and a builder sends no votes.
func TestTipAndVoteBatchesAreAnsweredAndNeverRun(t *testing.T) {
	builder := newMockBuilder(t)
	tipProgram := newKeys(t, 1)[0].PublicKey()
	h := startClient(t, builder, func(c *Client) { c.cfg.TipPaymentProgram = tipProgram })
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	keys := funded(t, env, 3, 1_000_000_000)
	h.startSlot(42, env, time.Second)

	tip := signed(t, solana.MessageVersionLegacy, []solana.Instruction{solana.NewInstruction(tipProgram, nil, []byte{1})}, keys[0])
	vote := signed(t, solana.MessageVersionLegacy, []solana.Instruction{solana.NewInstruction(solana.VoteProgramID, nil, []byte{1})}, keys[1])
	s.sendBatches(
		atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000), tip),
		atomicBatch(2, 42, true, transfer(t, keys[1], 1_000_000), vote),
		atomicBatch(3, 42, true, transfer(t, keys[2], 1_000_000)),
	)
	assert.Equal(t, transactionError(1, typespb.TransactionErrorReason_SANITIZE_FAILURE).String(), s.result(t, 1, 2*time.Second).GetNotCommitted().String())
	assert.Equal(t, deserializationError(1, typespb.DeserializationErrorReason_VOTE_TRANSACTION_FAILURE).String(), s.result(t, 2, 2*time.Second).GetNotCommitted().String())
	require.NotNil(t, s.result(t, 3, 2*time.Second).GetCommitted())
	assert.Len(t, env.Bank.ForgedTransactions(), 1)
}

// A builder gets its slot's shreds from the first one, the header, which goes
// out before the leader loop says the slot started. A local slot's last shreds
// go out after the loop said it ends, and the builder gets none of them.
func TestShredReceiversFollowTheActiveBuilder(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	gets := func(slot uint64) func() bool { return func() bool { return len(h.shreds.get(slot)) == 1 } }
	getsNone := func(slot uint64) func() bool { return func() bool { return len(h.shreds.get(slot)) == 0 } }
	require.Eventually(t, gets(42), 3*time.Second, time.Millisecond, "before its first slot starts")

	// Lost between slots: the next slot's header is not for the builder.
	setStandby(builder, s, true)
	require.Eventually(t, getsNone(42), time.Second, time.Millisecond)

	// Active again in a local slot: that slot's shreds stay here to the last
	// one, and the next slot's go to the builder from the first.
	h.startSlot(42, gatedBank(t), 5*time.Second)
	setStandby(builder, s, false)
	h.waitActive(t)
	require.Eventually(t, gets(43), time.Second, time.Millisecond)
	assert.Empty(t, h.shreds.get(42))
	h.c.SlotEnding(42)
	time.Sleep(20 * time.Millisecond)
	assert.Empty(t, h.shreds.get(42), "the footer is still to come")
	assert.Len(t, h.shreds.get(43), 1)
}

// idleClient is a client whose loop does not run, with a builder active, so
// that a test orders the leader loop's hooks and the client's own steps.
func idleClient() (*Client, *fakeShreds, *fakeJito, *activeBuilder) {
	shreds, jito := &fakeShreds{}, newFakeJito()
	c := NewClient(Config{Gossip: &fakeGossip{}, LocalTPU: localTPU, Shreds: shreds, Jito: jito})
	b := &activeBuilder{conn: 1, shreds: []*net.UDPAddr{{IP: net.IPv4(127, 0, 0, 1), Port: 1}}}
	c.active.Store(b)
	return c, shreds, jito, b
}

// The client's loop may hand a slot back after the leader loop ended it and
// started the next: neither the ended slot's bank nor the next slot's shreds
// change.
func TestLateHandBackLeavesTheNextSlotAlone(t *testing.T) {
	c, shreds, jito, b := idleClient()
	h := &clientHarness{c: c}
	env, next := gatedBank(t), gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	st := c.hooks[0].started
	c.SlotEnding(42)
	c.active.Store(nil)
	h.startSlot(43, next, 5*time.Second)
	c.active.Store(b)
	calls := len(jito.log())

	c.handBack(st, true)
	assert.False(t, env.Bank.TPUAllowed())
	assert.Len(t, jito.log(), calls, "the ended bank does not open")
	assert.Empty(t, shreds.get(43))
}

// The leader loop may abort a slot and open it again with another parent.
func TestAbortedLocalSlotReopensForTheBuilder(t *testing.T) {
	c, shreds, _, b := idleClient()
	h := &clientHarness{c: c}
	c.active.Store(nil)
	h.startSlot(42, gatedBank(t), 5*time.Second)
	c.SlotAborted(42, "test")
	c.active.Store(b)
	h.startSlot(42, gatedBank(t), 5*time.Second)
	assert.Len(t, shreds.get(42), 1)
}

// A batch that comes back once its handed-back slot is over does not open the
// dead bank.
func TestLateBatchDoesNotReopenItsSlot(t *testing.T) {
	for name, end := range map[string]func(*Client, blockprod.LeaderSlotInfo){
		"ended":          func(c *Client, _ blockprod.LeaderSlotInfo) { c.SlotEnding(42) },
		"drain deadline": func(_ *Client, info blockprod.LeaderSlotInfo) { time.Sleep(time.Until(info.DrainDeadline)) },
	} {
		t.Run(name, func(t *testing.T) {
			entered, release, hold := gateWorkers(t)
			builder := newMockBuilder(t)
			h := startClient(t, builder, withBeforeExecute(hold))
			s := builder.nextStream(t, 3*time.Second)
			h.waitActive(t)
			env := gatedBank(t)
			keys := funded(t, env, 1, 1_000_000_000)
			info := h.startSlot(42, env, 500*time.Millisecond)
			s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
			<-entered
			setStandby(builder, s, true)
			require.Eventually(t, func() bool { return h.c.active.Load() == nil }, 200*time.Millisecond, time.Millisecond)

			end(h.c, info)
			release()
			assert.Equal(t, typespb.SchedulingError_POH_TIMEOUT, schedulingErr(t, s.result(t, 1, time.Second)))
			time.Sleep(20 * time.Millisecond)
			assert.False(t, env.Bank.TPUAllowed())
			assert.NotContains(t, h.jito.log(), "open:42")
		})
	}
}

func TestBlockOwnedEndsWithTheSlot(t *testing.T) {
	h, _, _, _ := builderSlot(t, 0)
	require.Eventually(t, func() bool { return value(metrics.blockOwned) == 1 }, time.Second, time.Millisecond)
	h.c.SlotEnding(42)
	assert.Eventually(t, func() bool { return value(metrics.blockOwned) == 0 }, time.Second, time.Millisecond)
}
