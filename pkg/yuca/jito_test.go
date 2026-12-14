package yuca

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeJito reports a block builder and records the bundle stage's calls.
type fakeJito struct {
	mu       sync.Mutex
	fee      *harmonic.FeeInfo
	crankErr error
	calls    []string
}

func newFakeJito() *fakeJito {
	return &fakeJito{fee: &harmonic.FeeInfo{Pubkey: solana.PublicKey{7}, Commission: 5}}
}

func (j *fakeJito) FeeInfo() (harmonic.FeeInfo, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fee == nil {
		return harmonic.FeeInfo{}, false
	}
	return *j.fee, true
}

func (j *fakeJito) setFee(fee *harmonic.FeeInfo) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.fee = fee
}

func (j *fakeJito) setCrankErr(err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.crankErr = err
}

func (j *fakeJito) record(call string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.calls = append(j.calls, call)
}

func (j *fakeJito) Crank(bank *blockprod.WorkingBank) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.crankErr != nil {
		j.calls = append(j.calls, fmt.Sprintf("crank_failed:%d", bank.Slot()))
		return j.crankErr
	}
	j.calls = append(j.calls, fmt.Sprintf("crank:%d", bank.Slot()))
	return nil
}

func (j *fakeJito) Own()                             { j.record("own") }
func (j *fakeJito) Release()                         { j.record("release") }
func (j *fakeJito) Open(bank *blockprod.WorkingBank) { j.record(fmt.Sprintf("open:%d", bank.Slot())) }
func (j *fakeJito) Close(slot uint64)                { j.record(fmt.Sprintf("close:%d", slot)) }

// log returns the calls so far.
func (j *fakeJito) log() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.calls)
}

func (j *fakeJito) count(call string) int {
	n := 0
	for _, c := range j.log() {
		if c == call {
			n++
		}
	}
	return n
}

// builderSlot starts a client with an active builder and opens slot 42 for
// it, funding keys.
func builderSlot(t *testing.T, keys int, opts ...harnessOption) (*clientHarness, *mockStream, *blockprod.TestEnv, []solana.PrivateKey) {
	t.Helper()
	builder := newMockBuilder(t)
	h := startClient(t, builder, opts...)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	env := gatedBank(t)
	funds := funded(t, env, keys, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	return h, s, env, funds
}

// withJito gives the client j.
func withJito(j *fakeJito) harnessOption {
	return func(c *Client) { c.cfg.Jito = j }
}

func TestCrankLandsBeforeTheFirstBatch(t *testing.T) {
	j := newFakeJito()
	h, s, _, keys := builderSlot(t, 1, withJito(j), withBeforeExecute(func(seq uint32) { j.record(fmt.Sprintf("batch:%d", seq)) }))
	// The crank lands as the slot starts, batches or not.
	require.Eventually(t, func() bool { return h.jito.count("crank:42") == 1 }, time.Second, time.Millisecond)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	assert.NotNil(t, s.result(t, 1, 2*time.Second).GetCommitted())
	log := j.log()
	assert.Less(t, slices.Index(log, "crank:42"), slices.Index(log, "batch:1"), "%v", log)
	assert.Equal(t, 1, h.jito.count("crank:42"), "once per slot")
}

func TestFailedCrankHoldsTheBatches(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	s := builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	h.jito.setCrankErr(errors.New("no tip accounts"))
	env := gatedBank(t)
	keys := funded(t, env, 1, 1_000_000_000)
	h.startSlot(42, env, 5*time.Second)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	s.noResult(t, 1, 100*time.Millisecond)
	assert.Greater(t, h.jito.count("crank_failed:42"), 1, "retried")

	h.jito.setCrankErr(nil)
	assert.NotNil(t, s.result(t, 1, 2*time.Second).GetCommitted())
	assert.Equal(t, 1, h.jito.count("crank:42"))
}

func TestNewBlockBuilderCranksAgain(t *testing.T) {
	h, s, _, keys := builderSlot(t, 2)
	s.sendBatches(atomicBatch(1, 42, true, transfer(t, keys[0], 1_000_000)))
	assert.NotNil(t, s.result(t, 1, 2*time.Second).GetCommitted())
	assert.Equal(t, 1, h.jito.count("crank:42"))

	h.jito.setFee(&harmonic.FeeInfo{Pubkey: solana.PublicKey{8}, Commission: 6})
	s.sendBatches(atomicBatch(2, 42, true, transfer(t, keys[1], 1_000_000)))
	assert.NotNil(t, s.result(t, 2, 2*time.Second).GetCommitted())
	assert.Equal(t, 2, h.jito.count("crank:42"))
}

// since returns the calls after the first mark ones, and whether want is a
// subsequence of them.
func (j *fakeJito) since(mark int, want ...string) ([]string, bool) {
	log := j.log()[mark:]
	i := 0
	for _, call := range log {
		if i < len(want) && call == want[i] {
			i++
		}
	}
	return log, i == len(want)
}

// The bundle stage follows the builder: it owns the block while active, and
// gets it back, kept bundles first, in a slot this validator builds.
func TestBundleStageFollowsTheBuilder(t *testing.T) {
	builder := newMockBuilder(t)
	h := startClient(t, builder)
	builder.nextStream(t, 3*time.Second)
	h.waitActive(t)
	require.Eventually(t, func() bool { return h.jito.count("own") == 1 }, time.Second, time.Millisecond)

	// A builder slot: nothing opens to the stage.
	env := gatedBank(t)
	h.startSlot(42, env, 5*time.Second)
	require.Eventually(t, func() bool { return h.jito.count("crank:42") == 1 }, time.Second, time.Millisecond)
	assert.NotContains(t, h.jito.log(), "open:42")

	// The builder lost mid-slot: the rest of the slot is this validator's.
	mark := len(h.jito.log())
	builder.standby.Store(true)
	require.Eventually(t, env.Bank.TPUAllowed, 3*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return h.c.active.Load() == nil }, time.Second, time.Millisecond)
	log, ok := h.jito.since(mark, "release", "open:42")
	assert.True(t, ok, "%v", log)
	assert.NotContains(t, log, "own")
	mark = len(h.jito.log())
	h.c.SlotEnding(42)
	log, ok = h.jito.since(mark, "close:42")
	assert.True(t, ok, "%v", log)

	// A slot of this validator's from the start. The test banks are all
	// slot 42.
	next := gatedBank(t)
	mark = len(h.jito.log())
	h.startSlot(43, next, 5*time.Second)
	assert.True(t, next.Bank.TPUAllowed())
	log, ok = h.jito.since(mark, "release", "open:42")
	assert.True(t, ok, "%v", log)

	// The builder active again mid-slot: the slot stays this validator's,
	// and the builder takes the block when it ends.
	mark = len(h.jito.log())
	builder.standby.Store(false)
	h.waitActive(t)
	time.Sleep(20 * time.Millisecond)
	log, _ = h.jito.since(mark)
	assert.NotContains(t, log, "own")
	h.c.SlotAborted(43, "test")
	require.Eventually(t, func() bool {
		_, ok := h.jito.since(mark, "close:43", "own")
		return ok
	}, time.Second, time.Millisecond)
}
