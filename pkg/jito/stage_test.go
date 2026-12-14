package jito

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	packetpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/packet"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newEnv(t *testing.T, limits costmodel.Limits) *blockprod.TestEnv {
	t.Helper()
	env := blockprod.NewTestEnv(blockprod.TestEnvConfig{TPUGated: true, Limits: limits})
	t.Cleanup(env.Close)
	return env
}

func fundedKey(t *testing.T, envs ...*blockprod.TestEnv) solana.PrivateKey {
	t.Helper()
	key, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	for _, env := range envs {
		require.NoError(t, env.Fund(key.PublicKey(), 1_000_000_000))
	}
	return key
}

// signed is a transaction of instructions paid and signed by from.
func signed(t *testing.T, from solana.PrivateKey, blockhash solana.Hash, ixs ...solana.Instruction) *solana.Transaction {
	t.Helper()
	tx, err := solana.NewTransaction(ixs, blockhash, solana.TransactionPayer(from.PublicKey()))
	require.NoError(t, err)
	_, err = tx.Sign(func(solana.PublicKey) *solana.PrivateKey { return &from })
	require.NoError(t, err)
	return tx
}

// pay is a signed transfer of lamports from one key to another.
func pay(t *testing.T, from solana.PrivateKey, to solana.PublicKey, lamports uint64) *solana.Transaction {
	t.Helper()
	return signed(t, from, txfixture.TestBlockhash(), system.NewTransferInstruction(lamports, from.PublicKey(), to).Build())
}

func newAccount(t *testing.T) solana.PublicKey {
	t.Helper()
	key, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	return key.PublicKey()
}

// wireBundle is the Block Engine bundle of txs.
func wireBundle(t *testing.T, txs ...*solana.Transaction) *bundlepb.BundleUuid {
	t.Helper()
	b := &bundlepb.Bundle{}
	for _, tx := range txs {
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		b.Packets = append(b.Packets, &packetpb.Packet{Data: wire})
	}
	return &bundlepb.BundleUuid{Bundle: b, Uuid: "test"}
}

func balance(env *blockprod.TestEnv, key solana.PublicKey) uint64 {
	acct, ok := env.Bank.ReadAccount(key)
	if !ok {
		return 0
	}
	return acct.Lamports
}

// add parses bundles as the intake does and queues them, reporting why each
// was refused.
func add(s *Stage, bundles ...*bundlepb.BundleUuid) []rejection {
	in := intake{txV1Enabled: s.cfg.TxV1Enabled, blocked: s.cfg.TipPaymentProgram}
	var why []rejection
	for _, item := range bundles {
		b, r := in.parse(item.GetBundle(), s.now())
		why = append(why, r)
		if r == accepted {
			s.enqueue(b)
		}
	}
	return why
}

// run runs what the stage can run now.
func run(s *Stage) {
	for s.step() {
	}
}

func queued(s *Stage) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue) + len(s.retry)
}

func TestStageRunsBundlesInArrivalOrder(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{})
	from := fundedKey(t, env)
	first, second := newAccount(t), newAccount(t)
	// Both spend most of from's lamports: the one that arrives first lands.
	add(s, wireBundle(t, pay(t, from, second, 600_000_000)))
	add(s, wireBundle(t, pay(t, from, first, 600_000_000)))
	s.Open(env.Bank)
	run(s)
	assert.Equal(t, uint64(600_000_000), balance(env, second))
	assert.Zero(t, balance(env, first))
	assert.Zero(t, queued(s))
}

func TestStageBundleIsAllOrNothing(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{})
	rich, poor := fundedKey(t, env), fundedKey(t, env)
	to, toPoor := newAccount(t), newAccount(t)
	add(s, wireBundle(t, pay(t, rich, to, 1_000_000), pay(t, poor, toPoor, 2_000_000_000)))
	s.Open(env.Bank)
	run(s)
	assert.Zero(t, balance(env, to), "the first transaction is rolled back with the second")
	assert.Zero(t, queued(s))
}

func TestStageIntakeRefusals(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	tipProgram := newAccount(t)
	s := NewStage(StageConfig{TipPaymentProgram: tipProgram})
	from := fundedKey(t, env)
	tx := pay(t, from, newAccount(t), 1)
	badSig := pay(t, from, newAccount(t), 2)
	badSig.Signatures[0][0] ^= 0xff
	tip := signed(t, from, txfixture.TestBlockhash(), solana.NewInstruction(tipProgram, solana.AccountMetaSlice{}, []byte{1}))
	discarded := wireBundle(t, pay(t, from, newAccount(t), 3))
	discarded.Bundle.Packets[0].Meta = &packetpb.Meta{Flags: &packetpb.PacketFlags{Discard: true}}
	six := make([]*solana.Transaction, 6)
	for i := range six {
		six[i] = pay(t, from, newAccount(t), uint64(10+i))
	}
	why := add(s,
		wireBundle(t),
		wireBundle(t, six...),
		discarded,
		&bundlepb.BundleUuid{Bundle: &bundlepb.Bundle{Packets: []*packetpb.Packet{{Data: []byte{1, 2, 3}}}}},
		wireBundle(t, badSig),
		wireBundle(t, tx, tx),
		wireBundle(t, tip),
		wireBundle(t, tx),
		// The same bundle again while the first is queued.
		wireBundle(t, tx),
	)
	assert.Equal(t, []rejection{malformed, malformed, malformed, malformed, badSignature, duplicateTransaction, blocklisted, accepted, accepted}, why)
	assert.Equal(t, 1, queued(s), "the second copy is a duplicate")
}

func TestStageDropsExpiredAndProcessedBundles(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	now := time.Now()
	s := NewStage(StageConfig{})
	s.now = func() time.Time { return now }
	from := fundedKey(t, env)
	stale, landed := newAccount(t), newAccount(t)
	add(s, wireBundle(t, signed(t, from, solana.Hash{9}, system.NewTransferInstruction(1, from.PublicKey(), stale).Build())))
	tx := pay(t, from, landed, 1_000_000)
	require.Equal(t, blockprod.ForgeAccepted, env.Bank.ForgeBundle(blockprod.BundleInput{Transactions: []*solana.Transaction{tx}}).Result)
	add(s, wireBundle(t, tx))
	s.Open(env.Bank)
	run(s)
	assert.Zero(t, balance(env, stale))
	assert.Zero(t, queued(s))

	// A bundle queued past maxBundleAge goes, run or not.
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	s.Close(env.Bank.Slot())
	now = now.Add(maxBundleAge + time.Millisecond)
	s.expireAged()
	assert.Zero(t, queued(s))
}

// A bundle that does not fit the block runs first in the next bank.
func TestStageRetriesABundleOverTheBlockLimitInTheNextBank(t *testing.T) {
	small := newEnv(t, costmodel.Limits{BlockCost: 100, WritableAccountCost: 100, AllocatedDataSizeDelta: 1 << 20, MaxBatchBytes: 1 << 20, MaxEntryBytes: 1 << 20})
	s := NewStage(StageConfig{})
	from := fundedKey(t, small)
	to := newAccount(t)
	retried := pay(t, from, to, 1_000_000)
	add(s, wireBundle(t, retried))
	s.Open(small.Bank)
	run(s)
	assert.Zero(t, balance(small, to))
	require.Equal(t, 1, queued(s))
	s.Close(small.Bank.Slot())
	small.Close()

	next := newEnv(t, costmodel.Limits{})
	require.NoError(t, next.Fund(from.PublicKey(), 1_000_000_000))
	add(s, wireBundle(t, pay(t, from, newAccount(t), 2)))
	s.Open(next.Bank)
	s.mu.Lock()
	head := s.queue[0].txs[0].Signatures[0]
	s.mu.Unlock()
	assert.Equal(t, retried.Signatures[0], head, "the retried bundle runs first")
	run(s)
	assert.Equal(t, uint64(1_000_000), balance(next, to))
	assert.Zero(t, queued(s))
}

// crankRecorder is a crank that records the balance of watch each time it
// is built, and fails while failing is set.
type crankRecorder struct {
	mu      sync.Mutex
	env     *blockprod.TestEnv
	watch   solana.PublicKey
	seen    []uint64
	failing bool
}

func (c *crankRecorder) build(*blockprod.WorkingBank) ([]*solana.Transaction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, balance(c.env, c.watch))
	if c.failing {
		return nil, errors.New("tip state unreadable")
	}
	return nil, nil
}

func (c *crankRecorder) calls() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.seen...)
}

func TestStageCranksBeforeTheFirstBundle(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	now := time.Now()
	from := fundedKey(t, env)
	to := newAccount(t)
	crank := &crankRecorder{env: env, watch: to, failing: true}
	s := NewStage(StageConfig{Crank: crank.build})
	s.now = func() time.Time { return now }
	add(s, wireBundle(t, pay(t, from, to, 1_000_000)))
	s.Open(env.Bank)

	// The crank fails: no bundle runs, and it is tried again later.
	run(s)
	run(s)
	assert.Equal(t, []uint64{0}, crank.calls())
	assert.Zero(t, balance(env, to))
	now = now.Add(crankRetry)
	crank.mu.Lock()
	crank.failing = false
	crank.mu.Unlock()
	run(s)
	assert.Equal(t, []uint64{0, 0}, crank.calls(), "the crank lands before the bundle")
	assert.Equal(t, uint64(1_000_000), balance(env, to))

	// Once per bank.
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	run(s)
	assert.Len(t, crank.calls(), 2)
}

// The bundle stage follows a Yuca builder's ownership of the block.
func TestStageOwnership(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{})
	from := fundedKey(t, env)
	pending, kept1, kept2 := newAccount(t), newAccount(t), newAccount(t)
	add(s, wireBundle(t, pay(t, from, pending, 1)))

	// The builder takes the block: the pending bundle is deleted.
	s.Own()
	assert.Zero(t, queued(s))
	// Bundles that come now are kept, and never run while it owns the block.
	add(s, wireBundle(t, pay(t, from, kept1, 600_000_000)))
	add(s, wireBundle(t, pay(t, from, kept2, 600_000_000)))
	s.Open(env.Bank)
	run(s)
	assert.Zero(t, balance(env, kept1))
	assert.Equal(t, 2, queued(s))

	// The block comes back: the kept ones run first, in order.
	s.Release()
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	run(s)
	assert.Equal(t, uint64(600_000_000), balance(env, kept1))
	assert.Zero(t, balance(env, kept2), "the second kept bundle ran after the first")
	assert.Zero(t, balance(env, pending))
	assert.Zero(t, queued(s))
}

// Add never blocks: a full intake drops the message.
func TestStageAddNeverBlocks(t *testing.T) {
	s := NewStage(StageConfig{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range intakeCapacity + 10 {
			s.Add([]*bundlepb.BundleUuid{{}})
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Add blocked")
	}
}

// Run parses what Add queued and runs it in the open bank.
func TestStageRun(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{})
	from := fundedKey(t, env)
	to := newAccount(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	s.Open(env.Bank)
	s.Add([]*bundlepb.BundleUuid{wireBundle(t, pay(t, from, to, 1_000_000))})
	require.Eventually(t, func() bool { return balance(env, to) == 1_000_000 }, time.Second, time.Millisecond)
}

// A bundle that did not fit the block while the builder took the block was
// pending at the takeover: it is deleted, not kept for later.
func TestStageDeletesARetriedBundleTheBuilderTookTheBlockFrom(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{})
	from := fundedKey(t, env)
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	s.Open(env.Bank)
	s.mu.Lock()
	b := s.queue[0]
	s.queue = s.queue[1:]
	s.mu.Unlock()
	s.Own()
	s.settle(env.Bank, b, "retried")
	assert.Zero(t, queued(s))
	s.mu.Lock()
	assert.Zero(t, s.queuedTxs)
	s.mu.Unlock()
}

// The intake sees only static keys; the bank refuses the tip payment program
// when a lookup table loads it.
func TestStageBlocksTheTipPaymentProgramInTheBank(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	tipProgram := newAccount(t)
	s := NewStage(StageConfig{})
	require.Equal(t, []rejection{accepted}, add(s, wireBundle(t, pay(t, fundedKey(t, env), tipProgram, 1_000_000))))
	s.cfg.TipPaymentProgram = tipProgram
	s.Open(env.Bank)
	run(s)
	assert.Empty(t, env.Bank.ForgedTransactions())
	assert.Zero(t, queued(s), "refused, not retried")
}
