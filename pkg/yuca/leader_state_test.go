package yuca

import (
	"testing"
	"time"

	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLeaderStateWire(t *testing.T) {
	now := time.Unix(1000, 0)
	s := leaderState{slot: 42, cuRemaining: 7, parentSlot: 41, parentID: solana.Hash{1}, end: now.Add(300 * time.Millisecond)}
	msg, ok := s.wire(now)
	require.True(t, ok)
	assert.Equal(t, uint64(42), msg.GetSlot())
	assert.Equal(t, uint32(0), msg.GetTick())
	assert.Equal(t, uint32(7), msg.GetSlotCuBudgetRemaining())
	assert.Equal(t, uint64(41), msg.GetParentSlot())
	parentID := solana.Hash{1}
	assert.Equal(t, parentID[:], msg.GetParentBlockId())
	assert.Equal(t, uint64(300*time.Millisecond), msg.GetSlotRemainingNs())
	assert.Nil(t, msg.AtomicBatchesEnabled)

	// The remaining time is capped, and 0 once past the end, within the grace.
	s.end = now.Add(5 * time.Second)
	msg, _ = s.wire(now)
	assert.Equal(t, uint64(maxSlotRemaining), msg.GetSlotRemainingNs())
	s.end = now.Add(-leaderStateGrace)
	msg, ok = s.wire(now)
	require.True(t, ok)
	assert.Equal(t, uint64(0), msg.GetSlotRemainingNs())
	_, ok = s.wire(now.Add(time.Nanosecond))
	assert.False(t, ok, "past the grace")

	// No parent id, no parent.
	s = leaderState{slot: 42, parentSlot: 41, end: now.Add(time.Second)}
	msg, _ = s.wire(now)
	assert.Nil(t, msg.ParentSlot)
	assert.Nil(t, msg.ParentBlockId)
}

func TestLeaderStateTrackerPacing(t *testing.T) {
	now := time.Unix(1000, 0)
	var sent []*typespb.LeaderState
	accept := true
	send := func(msg *typespb.LeaderState) bool {
		if accept {
			sent = append(sent, msg)
		}
		return accept
	}
	var tr leaderStateTracker
	s := leaderState{slot: 42, cuRemaining: 100, parentSlot: 41, parentID: solana.Hash{1}, end: now.Add(400 * time.Millisecond)}

	tr.poll(s, now, send)
	require.Len(t, sent, 1, "a new slot goes at once")
	tr.poll(s, now.Add(10*time.Millisecond), send)
	assert.Len(t, sent, 1, "unchanged: nothing")
	s.cuRemaining = 90
	tr.poll(s, now.Add(11*time.Millisecond), send)
	assert.Len(t, sent, 2, "changed after the interval")
	s.cuRemaining = 80
	tr.poll(s, now.Add(12*time.Millisecond), send)
	assert.Len(t, sent, 2, "changed within the interval: waits")
	tr.poll(s, now.Add(16*time.Millisecond), send)
	assert.Len(t, sent, 3)
	s.parentSlot, s.parentID = 40, solana.Hash{2}
	tr.poll(s, now.Add(17*time.Millisecond), send)
	assert.Len(t, sent, 4, "a new parent goes at once")

	accept = false
	s = leaderState{slot: 43, end: now.Add(time.Second)}
	tr.poll(s, now.Add(18*time.Millisecond), send)
	assert.Len(t, sent, 4)
	accept = true
	tr.poll(s, now.Add(19*time.Millisecond), send)
	require.Len(t, sent, 5, "a blocked state is retried")
	assert.Equal(t, uint64(43), sent[4].GetSlot())

	s = leaderState{slot: 44, end: now}
	tr.poll(s, now.Add(leaderStateGrace+time.Millisecond), send)
	assert.Len(t, sent, 5, "expired")
}
