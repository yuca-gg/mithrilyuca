package yuca

import (
	"time"

	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// leaderStateInterval: within a slot, a changed state goes out at most
	// this often.
	leaderStateInterval = 5 * time.Millisecond
	// leaderStateGrace: a state whose slot ended longer ago is not sent.
	leaderStateGrace = 10 * time.Millisecond
	// maxSlotRemaining: the builder drops a LeaderState with more left. An
	// Alpenglow window's last block can start with its 4 slots, 1.6 s, left.
	maxSlotRemaining = 2 * time.Second
)

// leaderState is what the builder is told about a leader slot of its own.
type leaderState struct {
	slot        uint64
	cuRemaining uint32
	parentSlot  uint64
	// parentID is the parent's block id; zero when it is not known.
	parentID solana.Hash
	// end is when the leader stops taking batches for slot.
	end time.Time
}

// wire is the state as a LeaderState sent at now, or false once its slot
// ended more than leaderStateGrace before now. Alpenglow has no ticks during
// a slot, so tick is 0.
func (s leaderState) wire(now time.Time) (*typespb.LeaderState, bool) {
	if now.After(s.end.Add(leaderStateGrace)) {
		return nil, false
	}
	remaining := uint64(min(max(s.end.Sub(now), 0), maxSlotRemaining))
	msg := &typespb.LeaderState{
		Slot:                  s.slot,
		SlotCuBudgetRemaining: s.cuRemaining,
		SlotRemainingNs:       &remaining,
	}
	// The builder takes the parent slot and its block id together.
	if s.parentID != (solana.Hash{}) {
		msg.ParentSlot = &s.parentSlot
		msg.ParentBlockId = s.parentID[:]
	}
	return msg, true
}

// leaderStateTracker decides when a leader slot's state goes to the builder:
// at once on a new slot and when the parent changes, otherwise at most every
// leaderStateInterval and only when it changed, and never once the slot
// ended more than leaderStateGrace ago. A state send could not take stays
// due and is tried again.
type leaderStateTracker struct {
	last   leaderState
	lastAt time.Time
	sent   bool
}

// poll hands send the state if one is due at now.
func (t *leaderStateTracker) poll(state leaderState, now time.Time, send func(*typespb.LeaderState) bool) {
	urgent := !t.sent || t.last.slot != state.slot || t.last.parentSlot != state.parentSlot || t.last.parentID != state.parentID
	if !urgent && (now.Before(t.lastAt.Add(leaderStateInterval)) || state == t.last) {
		return
	}
	msg, ok := state.wire(now)
	if !ok {
		if urgent || state != t.last {
			metrics.leaderState.WithLabelValues("expired").Inc()
			t.last, t.lastAt, t.sent = state, now, true
		}
		return
	}
	if !send(msg) {
		metrics.leaderState.WithLabelValues("blocked").Inc()
		return
	}
	metrics.leaderState.WithLabelValues("sent").Inc()
	t.last, t.lastAt, t.sent = state, now, true
}
