package jito

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/gagliardetto/solana-go"
)

const (
	// maxQueuedTransactions bounds the transactions of the queued bundles, as
	// jito-solana's bundle storage does; a bundle past it is dropped.
	maxQueuedTransactions = 2_000
	// maxBundleAge drops a bundle queued this long. jito-solana drops every
	// queued bundle once this validator's next leader slot is far away.
	// TODO(yuca): Mithril's leader loop does not say when this validator leads
	// next, so bundles age out by wall clock instead: 20 slots of 400 ms,
	// jito-solana's hold window.
	maxBundleAge = 8 * time.Second
	// crankRetry is how soon a failed crank is tried again on the same bank.
	crankRetry = 10 * time.Millisecond
	// intakeCapacity holds the Block Engine messages waiting to be parsed; a
	// full intake drops the message, never holding up the Block Engine stream.
	intakeCapacity = 1024
	// stageTick paces bundle aging and crank retries.
	stageTick = 10 * time.Millisecond
)

// FeeSource reports the block builder the Block Engine last reported.
type FeeSource interface {
	FeeInfo() (harmonic.FeeInfo, bool)
}

// StageConfig configures a Stage.
type StageConfig struct {
	// Crank builds the transactions that must land in a bank before its first
	// bundle: none when the tip state is already right. Nil means no crank.
	Crank harmonic.CrankBuilder
	// TipPaymentProgram: a bundle naming it is refused, so only this
	// validator's crank moves the tips. The zero key refuses nothing.
	TipPaymentProgram solana.PublicKey
	TxV1Enabled       sigverify.TxV1Enabled
}

type received struct {
	bundles []*bundlepb.BundleUuid
	arrival time.Time
}

// Stage runs Block Engine bundles in this validator's own leader slots,
// beside the TPU: in arrival order, one at a time, each all or nothing with
// WorkingBank.ForgeBundle, which holds the bank lock throughout, so a bundle
// and a TPU transaction never interleave. The tip crank lands in a bank
// before its first bundle; until it does, no bundle runs there. A bundle that
// does not fit the block's limits runs first in the next bank.
//
// Under a Yuca builder, the stage follows the builder's ownership of the
// block: the bundles queued when the builder takes it are deleted, those that
// come while it owns it are kept and never run, and when the block comes back
// they run first, in order. A kept bundle the builder already landed fails
// whole, as already processed.
type Stage struct {
	cfg  StageConfig
	now  func() time.Time
	in   chan received
	wake chan struct{}

	mu sync.Mutex
	// owned: a Yuca builder owns the block.
	owned bool
	// bank is the leader bank bundles run in, or nil.
	bank        *blockprod.WorkingBank
	cranked     bool
	crankAt     time.Time
	crankFailed bool
	queue       []*bundle
	// retry holds the bundles that did not fit the block's limits.
	retry     []*bundle
	queuedTxs int
	// keys are the queued bundles' keys.
	keys map[[32]byte]struct{}
}

func NewStage(cfg StageConfig) *Stage {
	return &Stage{
		cfg:  cfg,
		now:  time.Now,
		in:   make(chan received, intakeCapacity),
		wake: make(chan struct{}, 1),
		keys: make(map[[32]byte]struct{}),
	}
}

// Add queues a Block Engine message's bundles. It never blocks: with the
// intake full the message is dropped.
func (s *Stage) Add(bundles []*bundlepb.BundleUuid) {
	select {
	case s.in <- received{bundles: bundles, arrival: s.now()}:
	default:
		metrics.intakeDropped.Inc()
		metrics.bundleStage.WithLabelValues("intake_full").Add(float64(len(bundles)))
	}
}

// Open lets bundles run in bank, a leader slot this validator builds, until
// Close. The crank lands there before its first bundle.
func (s *Stage) Open(bank *blockprod.WorkingBank) {
	s.mu.Lock()
	if s.bank != bank {
		s.bank = bank
		s.cranked, s.crankAt, s.crankFailed = false, time.Time{}, false
		s.queue = append(s.retry, s.queue...)
		s.retry = nil
	}
	s.mu.Unlock()
	s.signal()
}

// Close ends slot's bank for bundles.
func (s *Stage) Close(slot uint64) {
	s.mu.Lock()
	if s.bank != nil && s.bank.Slot() == slot {
		s.bank = nil
	}
	s.mu.Unlock()
}

// Own records that a Yuca builder took the block: the queued bundles are
// deleted, and the ones that come are kept until Release.
func (s *Stage) Own() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owned {
		return
	}
	s.owned = true
	deleted := len(s.queue) + len(s.retry)
	for _, b := range s.queue {
		s.forgetLocked(b)
	}
	for _, b := range s.retry {
		s.forgetLocked(b)
	}
	s.queue, s.retry = nil, nil
	metrics.yucaBlockEngine.WithLabelValues("deleted_at_takeover").Add(float64(deleted))
	metrics.bundlesQueued.Set(0)
}

// Release records that the block is back with this validator: the kept
// bundles run first, in order, once a bank is open.
func (s *Stage) Release() {
	s.mu.Lock()
	if s.owned {
		s.owned = false
		metrics.yucaBlockEngine.WithLabelValues("scheduled_after_handback").Add(float64(len(s.queue) + len(s.retry)))
	}
	s.mu.Unlock()
	s.signal()
}

// Crank lands bank's tip crank, if the tip state needs one.
func (s *Stage) Crank(bank *blockprod.WorkingBank) error {
	if s.cfg.Crank == nil {
		return nil
	}
	txs, err := s.cfg.Crank(bank)
	if err != nil {
		metrics.crank.WithLabelValues("creation_failed").Inc()
		return err
	}
	if len(txs) == 0 {
		metrics.crank.WithLabelValues("up_to_date").Inc()
		return nil
	}
	if r := bank.ForgeBundle(blockprod.BundleInput{Transactions: txs}); r.Result != blockprod.ForgeAccepted {
		metrics.crank.WithLabelValues("insertion_failed").Inc()
		return fmt.Errorf("crank bundle: %s", r.Result)
	}
	metrics.crank.WithLabelValues("inserted").Inc()
	return nil
}

// Run parses incoming bundles and runs queued ones until ctx ends.
func (s *Stage) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { s.intake(ctx) })
	wg.Go(func() { s.execute(ctx) })
	wg.Wait()
}

func (s *Stage) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Stage) intake(ctx context.Context) {
	in := intake{txV1Enabled: s.cfg.TxV1Enabled, blocked: s.cfg.TipPaymentProgram}
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-s.in:
			for _, item := range r.bundles {
				b, why := in.parse(item.GetBundle(), r.arrival)
				if why != accepted {
					metrics.bundleStage.WithLabelValues(rejectionNames[why]).Inc()
					continue
				}
				s.enqueue(b)
			}
			s.signal()
		}
	}
}

var rejectionNames = [...]string{accepted: "accepted", malformed: "malformed", badSignature: "bad_signature",
	duplicateTransaction: "duplicate_transaction", blocklisted: "blocklisted"}

func (s *Stage) enqueue(b *bundle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.has(b):
		metrics.bundleStage.WithLabelValues("duplicate").Inc()
		return
	case s.queuedTxs+len(b.txs) > maxQueuedTransactions:
		metrics.bundleStage.WithLabelValues("queue_full").Inc()
		return
	}
	if s.owned {
		metrics.yucaBlockEngine.WithLabelValues("kept").Inc()
	}
	s.keys[b.key] = struct{}{}
	s.queuedTxs += len(b.txs)
	s.queue = append(s.queue, b)
	metrics.bundleStage.WithLabelValues("queued").Inc()
	metrics.bundlesQueued.Set(float64(len(s.queue) + len(s.retry)))
}

func (s *Stage) has(b *bundle) bool {
	_, ok := s.keys[b.key]
	return ok
}

// forgetLocked drops b from the stage's accounting.
func (s *Stage) forgetLocked(b *bundle) {
	delete(s.keys, b.key)
	s.queuedTxs -= len(b.txs)
}

func (s *Stage) execute(ctx context.Context) {
	ticker := time.NewTicker(stageTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-ticker.C:
			s.expireAged()
		}
		for ctx.Err() == nil && s.step() {
		}
	}
}

// step lands the crank or runs the next bundle, and reports whether it did
// either.
func (s *Stage) step() bool {
	s.mu.Lock()
	bank := s.bank
	if bank == nil || s.owned || len(s.queue) == 0 {
		s.mu.Unlock()
		return false
	}
	if !s.cranked {
		if s.now().Before(s.crankAt) {
			s.mu.Unlock()
			return false
		}
		s.mu.Unlock()
		err := s.Crank(bank)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.bank != bank {
			return true
		}
		if err != nil {
			// No bundle runs in this bank until the crank lands.
			s.crankAt = s.now().Add(crankRetry)
			if !s.crankFailed {
				s.crankFailed = true
				mlog.Log.Warnf("Jito slot %d: tip crank failed, no bundle runs until it lands: %v", bank.Slot(), err)
			}
			return false
		}
		s.cranked = true
		return true
	}
	b := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.mu.Unlock()

	s.settle(bank, b, s.forge(bank, b))
	return true
}

// settle records what became of b, run in bank.
func (s *Stage) settle(bank *blockprod.WorkingBank, b *bundle, outcome string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case (outcome == "retried" || outcome == "no_bank") && s.owned:
		// The builder took the block meanwhile: it was pending then.
		s.forgetLocked(b)
		metrics.yucaBlockEngine.WithLabelValues("deleted_at_takeover").Inc()
		return
	case outcome == "retried":
		s.retry = append(s.retry, b)
	case outcome == "no_bank":
		// The bank froze under it: the next bank runs it first.
		s.queue = append([]*bundle{b}, s.queue...)
		if s.bank == bank {
			s.bank = nil
		}
	default:
		s.forgetLocked(b)
	}
	if outcome != "no_bank" {
		metrics.bundleStage.WithLabelValues(outcome).Inc()
	}
	metrics.bundlesQueued.Set(float64(len(s.queue) + len(s.retry)))
}

// forge runs b in bank and names what became of it: executed, expired,
// already_processed, failed, retried (it did not fit the block's limits) or
// no_bank (the bank no longer takes transactions).
func (s *Stage) forge(bank *blockprod.WorkingBank, b *bundle) string {
	for i, tx := range b.txs {
		if usesNonce(tx) {
			continue
		}
		switch bank.ClassifyBuffered(tx.Message.RecentBlockhash, b.messageHashes[i]) {
		case blockprod.BufferedExpired:
			return "expired"
		case blockprod.BufferedAlreadyProcessed:
			return "already_processed"
		}
	}
	switch bank.ForgeBundle(blockprod.BundleInput{Transactions: b.txs, Blocked: s.cfg.TipPaymentProgram}).Result {
	case blockprod.ForgeAccepted:
		return "executed"
	case blockprod.ForgeDroppedCost:
		return "retried"
	case blockprod.ForgeDroppedNoLeader:
		return "no_bank"
	case blockprod.ForgeDroppedAlreadyProcessed:
		return "already_processed"
	default:
		return "failed"
	}
}

// expireAged drops the bundles queued for maxBundleAge.
func (s *Stage) expireAged() {
	cutoff := s.now().Add(-maxBundleAge)
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := func(queue []*bundle) []*bundle {
		kept := queue[:0]
		for _, b := range queue {
			if b.arrival.Before(cutoff) {
				s.forgetLocked(b)
				metrics.bundleStage.WithLabelValues("expired").Inc()
				continue
			}
			kept = append(kept, b)
		}
		clear(queue[len(kept):])
		return kept
	}
	s.queue = keep(s.queue)
	s.retry = keep(s.retry)
	metrics.bundlesQueued.Set(float64(len(s.queue) + len(s.retry)))
}
