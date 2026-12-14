package yuca

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// maxBufferedTransactions bounds the transactions of the batches queued
	// and waiting for a slot; a batch past it is refused with CONTAINER_FULL,
	// as the BAM scheduler's container does.
	maxBufferedTransactions = 100_000
	// waitLimit is how long a batch for a later slot waits for that slot to
	// start before it is answered OUTSIDE_LEADER_SLOT: two slots, as the BAM
	// path stops holding batches once the leader is not about to lead.
	// TODO(yuca): Mithril's leader loop does not say when this validator
	// leads next, so a batch for a slot of the next leader window waits only
	// this long instead of until that window.
	waitLimit = 800 * time.Millisecond
)

// slotState is one leader slot: the builder's if it was active as the slot
// started, this validator's own otherwise.
type slotState struct {
	slot          uint64
	parentSlot    uint64
	parentID      solana.Hash
	bank          *blockprod.WorkingBank
	end           time.Time
	drainDeadline time.Time
	// owner is the connection whose builder builds the slot, 0 for a local
	// slot.
	owner uint64
	// done: the slot ended or was aborted.
	done bool
	// stopped: no batch is admitted or started any more.
	stopped         bool
	deadlineExpired bool
	handedBack      bool
	reported        bool

	sched schedule
	nodes []*bundleNode
	// nextSeq orders the slot's batches as they arrived.
	nextSeq uint64
	// running counts batches executing. After a hand-back the TPU opens only
	// once none are, since they keep their account locks until they finish.
	running     int
	maxParallel int
	tpuOnDrain  bool
	// cranked is the block builder the slot's tip crank landed with; no
	// batch starts before it does.
	cranked *harmonic.FeeInfo
	// outstanding counts admitted batches that have not finished; the leader
	// loop reads it.
	outstanding atomic.Int64
	// Counts for the slot's log line.
	committed, failed, refused, retired, late uint64
}

// HoldSlot keeps a builder slot open past its end while a batch admitted for
// it has yet to finish. The drain deadline bounds the hold. It runs on the
// leader loop's goroutine.
func (c *Client) HoldSlot(slot uint64) bool {
	st := c.holding.Load()
	return st != nil && st.slot == slot && st.outstanding.Load() > 0
}

func (c *Client) DrainStatus(slot uint64) blockprod.SlotDrainStatus {
	st := c.holding.Load()
	if st == nil || st.slot != slot {
		return blockprod.SlotDrainStatus{}
	}
	return blockprod.SlotDrainStatus{Outstanding: st.outstanding.Load()}
}

// Released is signaled when the held slot may end.
func (c *Client) Released() <-chan struct{} {
	return c.released
}

func (c *Client) signalRelease() {
	select {
	case c.released <- struct{}{}:
	default:
	}
}

// endHold stops holding st's slot open.
func (c *Client) endHold(st *slotState) {
	if c.holding.CompareAndSwap(st, nil) {
		c.signalRelease()
	}
}

// releaseIfDrained lets the leader loop end a held slot as soon as it is
// past its end and every batch admitted has finished.
func (c *Client) releaseIfDrained(st *slotState) {
	if st != nil && c.holding.Load() == st && !c.now().Before(st.end) && !c.HoldSlot(st.slot) {
		c.signalRelease()
	}
}

// SlotStarted runs under the leader loop's lock, before the bank is
// published. The slot is the builder's if one is active now; otherwise the
// TPU opens before the bank is published.
func (c *Client) SlotStarted(info blockprod.LeaderSlotInfo) {
	st := &slotState{
		slot:          info.Slot,
		parentSlot:    info.ParentSlot,
		parentID:      info.ParentBlockID,
		bank:          info.Bank,
		end:           info.End,
		drainDeadline: info.DrainDeadline,
	}
	b := c.active.Load()
	local := b == nil || info.End.IsZero()
	c.ownMu.Lock()
	c.open = st
	if local {
		c.builderFrom = st.slot + 1
	} else {
		// An aborted slot may open again.
		c.builderFrom = min(c.builderFrom, st.slot)
	}
	c.ownMu.Unlock()
	c.setReceivers()
	if local {
		c.openLocal(st)
	} else {
		st.owner = b.conn
		c.holding.Store(st)
		c.ownBlock()
	}
	c.post(hookMessage{started: st})
}

// SlotEnding runs under the leader loop's lock just before the bank freezes.
func (c *Client) SlotEnding(slot uint64) {
	c.closeLocal(slot)
	c.post(hookMessage{ended: slot})
}

// SlotAborted runs under the leader loop's lock when the slot is abandoned.
func (c *Client) SlotAborted(slot uint64, reason string) {
	c.closeLocal(slot)
	c.post(hookMessage{ended: slot, reason: reason})
}

// setReceivers points the leader shreds at the active builder. It reads what
// is current under ownMu, so the last of two concurrent calls is right. The
// slot bound keeps a local slot's shreds here while the next slot's header,
// which goes out before SlotStarted, reaches the builder: a local slot's last
// shreds go out after SlotEnding, too late to set the receivers then.
func (c *Client) setReceivers() {
	c.ownMu.Lock()
	defer c.ownMu.Unlock()
	var receivers []*net.UDPAddr
	if b := c.active.Load(); b != nil {
		receivers = b.shreds
	}
	c.cfg.Shreds.SetExtraReceivers(receivers, c.builderFrom)
}

// keepSlot makes the rest of st this validator's own, unless the leader loop
// ended it.
func (c *Client) keepSlot(st *slotState) {
	c.ownMu.Lock()
	if c.open == st {
		c.builderFrom = st.slot + 1
	}
	c.ownMu.Unlock()
	c.setReceivers()
}

// openLocal opens st's bank to this validator's own work, unless the leader
// loop ended it: the TPU, and the Block Engine bundles, the ones kept while
// the builder owned the block first.
func (c *Client) openLocal(st *slotState) {
	c.ownMu.Lock()
	defer c.ownMu.Unlock()
	if c.open != st {
		return
	}
	st.bank.AllowTPU()
	if c.cfg.Jito == nil {
		return
	}
	c.cfg.Jito.Release()
	c.cfg.Jito.Open(st.bank)
}

// closeLocal ends slot for the bundle stage.
func (c *Client) closeLocal(slot uint64) {
	c.ownMu.Lock()
	defer c.ownMu.Unlock()
	if c.open != nil && c.open.slot == slot {
		c.open = nil
	}
	if c.cfg.Jito != nil {
		c.cfg.Jito.Close(slot)
	}
}

// ownBlock gives the block to the builder: the Block Engine bundles pending
// are deleted, and the ones that come are kept.
func (c *Client) ownBlock() {
	if c.cfg.Jito == nil {
		return
	}
	c.ownMu.Lock()
	defer c.ownMu.Unlock()
	c.cfg.Jito.Own()
}

// takeBlock gives the block to the active builder unless this validator
// builds the slot under way, which stays its own to the end: the takeover
// waits for it.
func (c *Client) takeBlock() {
	if c.cfg.Jito == nil {
		return
	}
	c.ownMu.Lock()
	defer c.ownMu.Unlock()
	if c.open == nil || c.open.slot >= c.builderFrom {
		c.cfg.Jito.Own()
	}
}

func (c *Client) post(msg hookMessage) {
	c.hooksMu.Lock()
	c.hooks = append(c.hooks, msg)
	c.hooksMu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Client) worker(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case n := <-c.work:
			if c.beforeExecute != nil {
				c.beforeExecute(n.batch.seqID)
			}
			n.executed = n.st.bank.ExecuteBundle(n.prepared)
			select {
			case c.done <- n:
			case <-stop:
				return
			}
		}
	}
}

func (c *Client) drainHooks() {
	c.hooksMu.Lock()
	hooks := c.hooks
	c.hooks = nil
	c.hooksMu.Unlock()
	ended := false
	for _, msg := range hooks {
		if msg.started != nil {
			c.startSlot(msg.started)
			continue
		}
		ended = true
		if st := c.st; st != nil && st.slot == msg.ended && !st.done {
			c.finishSlot(st, msg.reason)
		}
	}
	if ended && c.active.Load() != nil {
		// A slot of this validator's may have ended under an active builder.
		c.takeBlock()
	}
}

func (c *Client) startSlot(st *slotState) {
	if c.st != nil && !c.st.done {
		c.finishSlot(c.st, "replaced")
	}
	c.st = st
	c.lastSlot = st.slot
	c.leader = leaderStateTracker{}
	owner := "local"
	if st.owner != 0 {
		owner = "builder"
	}
	metrics.slotsOwned.WithLabelValues(owner).Inc()
	setGauge(metrics.blockOwned, st.owner != 0)
	if a := c.active.Load(); st.owner != 0 && (a == nil || a.conn != st.owner) {
		// The builder stopped being active between the leader loop reading
		// it and now; its loss handed back only the slots this loop knew of.
		c.handBack(st, true)
	}
	// A builder slot's crank lands at once, batches or not.
	c.dispatch(st)
	waiting := c.waiting
	c.waiting = nil
	for _, b := range waiting {
		c.bufferedTxs -= len(b.txs)
		c.handleBatch(b)
	}
}

// finishSlot ends st: its queued batches are answered OUTSIDE_LEADER_SLOT,
// and the ones executing are answered when they come back.
func (c *Client) finishSlot(st *slotState, reason string) {
	c.expireDrain(st)
	c.closeSlot(st, typespb.SchedulingError_OUTSIDE_LEADER_SLOT)
	st.done = true
	setGauge(metrics.blockOwned, false)
	if reason != "" {
		mlog.Log.Infof("Yuca slot %d aborted: %s", st.slot, reason)
	}
	c.reportFinished(st)
}

// closeSlot stops admission to st and answers its batches not executing with
// reason.
func (c *Client) closeSlot(st *slotState, reason typespb.SchedulingError) {
	st.stopped = true
	c.endHold(st)
	st.sched.close()
	for _, n := range st.nodes {
		if !n.done && !n.running {
			c.answer(n.batch, notCommittedResult(n.batch.seqID, schedulingError(reason)))
			c.finishBundle(n)
		}
	}
	st.nodes = nil
}

// handBack gives the slot back to this validator. lost: its builder stopped
// being active, and the batches not started are dropped unanswered, as the
// builder knows its session ended; otherwise they are answered. The ones
// executing finish and are answered. The TPU opens once none are executing,
// if the slot has not ended.
func (c *Client) handBack(st *slotState, lost bool) {
	if st == nil || st.done || st.owner == 0 || st.handedBack {
		return
	}
	st.handedBack = true
	c.keepSlot(st)
	setGauge(metrics.blockOwned, false)
	wasStopped := st.stopped
	if lost {
		for _, n := range st.nodes {
			if !n.done && !n.running {
				metrics.batchRx.WithLabelValues("retired").Inc()
				st.retired++
				c.finishBundle(n)
			}
		}
	}
	c.closeSlot(st, typespb.SchedulingError_OUTSIDE_LEADER_SLOT)
	if wasStopped || !c.now().Before(st.end) {
		return
	}
	if lost {
		mlog.Log.Infof("Yuca slot %d: builder lost, this validator builds the rest", st.slot)
	}
	if st.running > 0 {
		st.tpuOnDrain = true
		return
	}
	c.openLocal(st)
}

// handleBatch answers a batch the builder sent, or admits it to its slot.
func (c *Client) handleBatch(b *batch) {
	a := c.active.Load()
	switch {
	case c.connOf(b.conn) == nil:
		// Its connection is gone; nothing could carry the answer.
		metrics.batchRx.WithLabelValues("stale").Inc()
		return
	case a == nil || a.conn != b.conn:
		// Its builder is not the active one: its slot is over as far as it
		// goes.
		metrics.batchRx.WithLabelValues("not_active").Inc()
		c.answer(b, notCommittedResult(b.seqID, schedulingError(typespb.SchedulingError_OUTSIDE_LEADER_SLOT)))
		return
	case b.refused != nil:
		label := "malformed"
		if _, empty := b.refused.GetReason().(*typespb.NotCommitted_DeserializationError); empty &&
			b.refused.GetDeserializationError().GetReason() == typespb.DeserializationErrorReason_EMPTY {
			label = "empty"
		}
		metrics.batchRx.WithLabelValues(label).Inc()
		c.answer(b, notCommittedResult(b.seqID, b.refused))
		return
	}
	if st := c.st; st != nil && !st.done {
		c.expireDrain(st)
		switch {
		case b.maxScheduleSlot < st.slot:
			c.late(b)
			return
		case st.owner != b.conn:
			// This validator builds the slot itself.
			metrics.batchRx.WithLabelValues("not_owned").Inc()
			c.answer(b, notCommittedResult(b.seqID, schedulingError(typespb.SchedulingError_CONTAINER_FULL)))
			return
		case !st.stopped:
			c.admit(st, b)
			return
		}
	}
	// No slot takes batches now: the next may, if the batch allows it.
	if b.maxScheduleSlot <= c.lastSlot {
		c.late(b)
		return
	}
	if c.bufferedTxs+len(b.txs) > maxBufferedTransactions {
		c.noRoom(b)
		return
	}
	c.waiting = append(c.waiting, b)
	c.bufferedTxs += len(b.txs)
}

func (c *Client) late(b *batch) {
	metrics.batchRx.WithLabelValues("late").Inc()
	if c.st != nil {
		c.st.late++
	}
	c.answer(b, notCommittedResult(b.seqID, schedulingError(typespb.SchedulingError_OUTSIDE_LEADER_SLOT)))
}

func (c *Client) noRoom(b *batch) {
	metrics.batchRx.WithLabelValues("no_room").Inc()
	c.answer(b, notCommittedResult(b.seqID, schedulingError(typespb.SchedulingError_CONTAINER_FULL)))
}

// expireWaiting answers the batches that waited for a slot for too long.
func (c *Client) expireWaiting() {
	cutoff := c.now().Add(-waitLimit)
	kept := c.waiting[:0]
	for _, b := range c.waiting {
		if b.arrival.Before(cutoff) {
			c.bufferedTxs -= len(b.txs)
			c.late(b)
			continue
		}
		kept = append(kept, b)
	}
	clear(c.waiting[len(kept):])
	c.waiting = kept
}

// admit schedules a batch in the builder's slot after every earlier batch it
// conflicts with.
func (c *Client) admit(st *slotState, b *batch) {
	if c.bufferedTxs+len(b.txs) > maxBufferedTransactions {
		c.noRoom(b)
		return
	}
	prepared, result := st.bank.PrepareBundle(b.txs, b.revert)
	if result.Result != blockprod.ForgeAccepted {
		metrics.batchRx.WithLabelValues("refused").Inc()
		st.refused++
		c.answer(b, notCommittedResult(b.seqID, bundleFailure(result)))
		return
	}
	if i := prepared.Loads(c.cfg.TipPaymentProgram); i >= 0 {
		metrics.batchRx.WithLabelValues("refused").Inc()
		st.refused++
		c.answer(b, notCommittedResult(b.seqID, transactionError(uint32(i), typespb.TransactionErrorReason_SANITIZE_FAILURE)))
		return
	}
	metrics.batchRx.WithLabelValues("published").Inc()
	metrics.txnPublished.Add(float64(len(b.txs)))
	st.nextSeq++
	n := &bundleNode{st: st, seq: st.nextSeq, batch: b, prepared: prepared}
	st.nodes = append(st.nodes, n)
	st.outstanding.Add(1)
	c.pending.Add(1)
	c.bufferedTxs += len(b.txs)
	st.sched.add(n, prepared.Accounts)
	c.dispatch(st)
}

// dispatch hands ready batches to idle workers, once the slot's tip crank
// landed.
func (c *Client) dispatch(st *slotState) {
	if st == nil || st.stopped || c.expireDrain(st) || !c.crankReady(st) {
		return
	}
	for !st.stopped && c.busy < c.workers {
		if c.expireDrain(st) {
			return
		}
		n := st.sched.next()
		if n == nil {
			return
		}
		c.busy++
		st.running++
		n.running = true
		st.maxParallel = max(st.maxParallel, st.running)
		c.work <- n
	}
}

// crankReady lands the tip crank of a builder slot and reports whether
// batches may start. The crank lands before the first batch, against the
// block builder the Block Engine reports; when that changes mid-slot, no
// batch starts until the ones executing finish and the crank lands again. A
// crank that fails hands the slot back: nothing in the bank changes before
// the next slot that would make a retry land.
func (c *Client) crankReady(st *slotState) bool {
	if st.owner == 0 || st.handedBack || c.cfg.Jito == nil {
		return true
	}
	fee, ok := c.cfg.Jito.FeeInfo()
	switch {
	case !ok:
		return false
	case st.cranked != nil && *st.cranked == fee:
		return true
	case st.running > 0:
		return false
	}
	if err := c.cfg.Jito.Crank(st.bank); err != nil {
		mlog.Log.Warnf("Yuca slot %d: tip crank failed, the slot goes back to this validator: %v", st.slot, err)
		c.handBack(st, false)
		return false
	}
	st.cranked = &fee
	return true
}

// complete commits a batch a worker executed and answers it. Batches commit
// in the order they finish, which keeps arrival order for any two that
// conflict.
func (c *Client) complete(n *bundleNode) {
	c.busy--
	st := n.st
	expired := c.expireDrain(st)
	st.running--
	n.running = false
	b := n.batch
	switch {
	case st.done || expired:
		// The slot is over; its bank no longer takes batches.
		n.executed.Discard()
		st.failed++
		c.answer(b, notCommittedResult(b.seqID, schedulingError(typespb.SchedulingError_POH_TIMEOUT)))
		c.finishBundle(n)
	default:
		result := st.bank.CommitBundle(n.executed)
		n.executed = nil
		switch result.Result {
		case blockprod.ForgeAccepted:
			st.committed++
			c.answer(b, committedResult(b.seqID, result.Outcomes))
			c.finishBundle(n)
		case blockprod.ForgeDroppedCost:
			if st.running > 0 && !st.stopped {
				// What is executing may still free room.
				st.sched.retryLater(n)
				break
			}
			fallthrough
		default:
			st.failed++
			c.answer(b, notCommittedResult(b.seqID, bundleFailure(result)))
			c.finishBundle(n)
			if result.Result == blockprod.ForgeDroppedNoLeader {
				// The bank froze: the slot is over.
				c.closeSlot(st, typespb.SchedulingError_OUTSIDE_LEADER_SLOT)
			}
		}
		if !st.stopped {
			st.sched.requeueRetries()
		}
	}
	if st.running == 0 && st.tpuOnDrain {
		st.tpuOnDrain = false
		if !st.done && !expired {
			c.openLocal(st)
		}
	}
	c.dispatch(st)
	c.reportFinished(st)
}

// expireDrain closes admission once the drain deadline passed and answers
// the batches not started. Running ones execute against scratch state;
// complete discards them. Nothing already committed is rolled back.
func (c *Client) expireDrain(st *slotState) bool {
	if st == nil || st.drainDeadline.IsZero() || c.now().Before(st.drainDeadline) {
		return false
	}
	if !st.deadlineExpired {
		st.deadlineExpired = true
		c.closeSlot(st, typespb.SchedulingError_OUTSIDE_LEADER_SLOT)
	}
	return true
}

// finishBundle releases a batch that will not execute again.
func (c *Client) finishBundle(n *bundleNode) {
	n.st.sched.finish(n)
	n.st.outstanding.Add(-1)
	c.pending.Add(-1)
	c.bufferedTxs -= len(n.batch.txs)
}

// reportFinished logs a builder slot once it ended and its last batch came
// back.
func (c *Client) reportFinished(st *slotState) {
	if !st.done || st.running != 0 || st.reported || st.owner == 0 {
		return
	}
	st.reported = true
	metrics.maxParallel.Observe(float64(st.maxParallel))
	mlog.Log.Infof("Yuca slot %d: committed=%d failed=%d refused=%d retired=%d late=%d parallel=%d",
		st.slot, st.committed, st.failed, st.refused, st.retired, st.late, st.maxParallel)
}
