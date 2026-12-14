package yuca

import (
	"context"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	apipb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/api"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// tick paces the client: results, leader states, drain deadlines and the
	// TPU grace are looked at this often.
	tick = time.Millisecond
	// maxQueuedResults bounds the results waiting for the scheduler stream.
	// Past it a result is dropped and the session closed, since the builder
	// would never learn that batch's outcome.
	maxQueuedResults = 2048
	// maxResultsPerMessage bounds the results of one message.
	maxResultsPerMessage = 64
	// tpuGrace is how long gossip keeps advertising the TPU of a builder that
	// stopped being active, so a short outage leaves gossip alone.
	tpuGrace = 5 * time.Second
)

// Jito is the Jito Block Engine side of the client: the block builder the
// Block Engine reports, which the tip crank names, the crank itself, and the
// bundle stage that runs Block Engine bundles in this validator's own slots.
type Jito interface {
	FeeInfo() (harmonic.FeeInfo, bool)
	// Crank lands bank's tip crank, if the tip state needs one.
	Crank(bank *blockprod.WorkingBank) error
	// Own: the builder took the block; Release: it is back with this
	// validator.
	Own()
	Release()
	// Open lets bundles run in bank until Close of its slot.
	Open(bank *blockprod.WorkingBank)
	Close(slot uint64)
}

// ShredReceivers takes the addresses that get a copy of every leader shred
// of fromSlot and later besides Turbine's.
type ShredReceivers interface {
	SetExtraReceivers(receivers []*net.UDPAddr, fromSlot uint64)
}

// Config wires a Client.
type Config struct {
	// Builders are the builders' plaintext gRPC addresses: the primary, then
	// the secondary if any, another builder (CheckBuilders). The admin RPC
	// changes them at run time.
	Builders []Builder
	// Identity signs the builder's auth challenges.
	Identity    *identity.Holder
	TxV1Enabled sigverify.TxV1Enabled
	// TipPaymentProgram: a batch that loads it is refused, so only the tip
	// crank moves the tips. The zero key refuses nothing.
	TipPaymentProgram solana.PublicKey
	// Workers execute batches that do not conflict in parallel. Zero means
	// one.
	Workers int
	// Gossip advertises the TPU: the active builder's, the last one's for
	// tpuGrace after none is, LocalTPU otherwise.
	Gossip   harmonic.TPUAdvertiser
	LocalTPU gossip.TPUSockets
	// Shreds gets the active builder's shred receivers, from the first slot
	// that can be the builder's.
	Shreds ShredReceivers
	// Jito, if set, is the Block Engine side. No builder is active until the
	// Block Engine has reported a block builder, since the crank that lands
	// before a builder slot's first batch names it: without Jito the builder
	// never builds.
	Jito Jito
	// Bundles are the Block Engine's bundles, copied for the active builder.
	Bundles <-chan *bundlepb.BundleUuid
	// BundleStreams is how many ForwardBundles streams a live session opens,
	// 1 to MaxBundleStreams. Zero means one.
	BundleStreams int
}

type hookMessage struct {
	started *slotState
	ended   uint64
	reason  string
}

// activeBuilder is the live connection whose builder is active, as the
// leader loop reads it when a slot starts.
type activeBuilder struct {
	conn uint64
	// index is the builder's: 0 the primary, 1 the secondary.
	index  int
	shreds []*net.UDPAddr
}

// connState is a live connection to a builder.
type connState struct {
	id       uint64
	outbound chan<- *apipb.SchedulerMessage
	close    context.CancelCauseFunc
	standby  bool
	// configured: a config came on this connection.
	configured bool
	// tpu is the last usable TPU the builder gave.
	tpu     *harmonic.TPUConfig
	shreds  []*net.UDPAddr
	results []queuedResult
	// bundleStreams are the open ForwardBundles streams, by index; bundleNext
	// is the one the next bundle tries first.
	bundleStreams [MaxBundleStreams]*bundleStream
	bundleNext    int
}

type queuedResult struct {
	result  *typespb.AtomicTxnBatchResult
	arrival time.Time
}

// Client connects the validator to a primary and optionally a secondary Yuca
// builder and runs its leader slots on the active one: the first whose
// session is healthy, not on standby and with a usable TPU. A slot that
// starts while a builder is active is that builder's, whose batches execute
// in it; any other slot is this validator's own. It is the leader loop's
// LeaderHooks and DeadlineSlotHolder.
type Client struct {
	cfg     Config
	now     func() time.Time
	events  chan sessionEvent
	control control
	// bundleStreams is how many ForwardBundles streams each session opens.
	bundleStreams int
	// nextConn numbers the connections of both sessions.
	nextConn atomic.Uint64

	hooksMu sync.Mutex
	hooks   []hookMessage
	wake    chan struct{}

	// active is the builder that gets the next slot, or nil.
	active atomic.Pointer[activeBuilder]
	// holding is the builder slot the leader loop holds open while its
	// batches finish, or nil.
	holding  atomic.Pointer[slotState]
	released chan struct{}

	workers int
	work    chan *bundleNode
	done    chan *bundleNode
	// beforeExecute, if set, runs on the worker before each batch executes.
	// Tests use it to hold workers.
	beforeExecute func(seqID uint32)
	// pending counts admitted batches of any slot that have not finished.
	pending atomic.Int64
	// ownMu orders the bundle stage's ownership calls and the shred receivers
	// between the leader loop's hooks and Run. open is the slot the leader
	// loop has under way, or nil. builderFrom is the first slot whose shreds
	// the active builder gets: past open if this validator builds that itself.
	ownMu       sync.Mutex
	open        *slotState
	builderFrom uint64

	// The rest belongs to Run's goroutine.
	runCtx   context.Context
	runners  sync.WaitGroup
	enabled  bool
	sessions []*builderSession
	// lastActive is the index of the builder active last, -1 before any;
	// bothActive: both builders say they build.
	lastActive int
	bothActive bool
	busy       int
	st         *slotState
	lastSlot   uint64
	leader     leaderStateTracker
	// waiting holds batches for a slot that has not started.
	waiting []*batch
	// bufferedTxs counts the transactions of the batches waiting, queued or
	// executing.
	bufferedTxs int
	advert      *harmonic.TPUAdvertisement
	// advertised is the builder TPU gossip has, or nil. lostAt is when no
	// builder was active any more while gossip had one's TPU, zero if one
	// is.
	advertised *harmonic.TPUConfig
	lostAt     time.Time
	// bundles wait for a bundle stream with room, in order; bundleFull marks
	// the streams found full for the head, each counted once.
	bundles      []*typespb.ForwardedBundle
	bundleFull   uint8
	nextBundleID uint64
	// blockBuilder: the Block Engine has reported a block builder; checked:
	// blockBuilder was looked at.
	blockBuilder, blockBuilderChecked bool
}

var (
	_ blockprod.LeaderHooks        = (*Client)(nil)
	_ blockprod.DeadlineSlotHolder = (*Client)(nil)
)

// NewClient makes a client of cfg, enabled. Run runs it.
func NewClient(cfg Config) *Client {
	workers := max(cfg.Workers, 1)
	return &Client{
		cfg:           cfg,
		now:           time.Now,
		events:        make(chan sessionEvent, eventCapacity),
		control:       control{enabled: true, builders: slices.Clone(cfg.Builders), changed: make(chan struct{}, 1)},
		bundleStreams: min(max(cfg.BundleStreams, 1), MaxBundleStreams),
		lastActive:    -1,
		wake:          make(chan struct{}, 1),
		released:      make(chan struct{}, 1),
		workers:       workers,
		work:          make(chan *bundleNode, workers),
		done:          make(chan *bundleNode, workers),
		advert:        harmonic.NewTPUAdvertisement(cfg.Gossip, cfg.LocalTPU),
	}
}

// Run keeps the builder sessions and runs slots until ctx ends. Batches
// execute on worker goroutines; everything else, commits included, happens
// here.
func (c *Client) Run(ctx context.Context) {
	defer setGauge(metrics.enabled, false)
	// The relayer half of TPUAdvertisement is the builder here; its block
	// engine half has no counterpart and stays healthy.
	if err := c.advert.SetBlockEngineHealthy(true); err != nil {
		mlog.Log.Warnf("Yuca: advertising the TPU: %v", err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range c.workers {
		wg.Go(func() { c.worker(stop) })
	}
	c.runCtx = ctx
	setGauge(metrics.bundleTile, c.cfg.Jito != nil)
	defer func() {
		// ctx ended, and with it every session.
		c.runners.Wait()
		close(stop)
		wg.Wait()
		c.active.Store(nil)
		c.setReceivers()
		if err := c.advert.SetRelayer(nil); err != nil {
			mlog.Log.Warnf("Yuca: advertising the local TPU: %v", err)
		}
	}()

	c.followConfig()
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.control.changed:
			c.drainHooks()
			c.followConfig()
		case <-c.wake:
			c.drainHooks()
		case e := <-c.events:
			c.drainHooks()
			c.handleSession(e)
		case b := <-c.cfg.Bundles:
			c.onBundle(b)
		case n := <-c.done:
			c.drainHooks()
			c.complete(n)
			if c.st != nil && c.st != n.st {
				// An old slot's batch may have held the last worker when the
				// new slot queued its batches; its return must start them.
				c.dispatch(c.st)
			}
		case <-ticker.C:
			c.drainHooks()
			if c.activeStale() {
				// The Block Engine reported its first block builder.
				c.refreshActive()
			}
			c.dispatch(c.st)
			c.expireDrain(c.st)
			c.expireWaiting()
			c.sendLeaderState()
			c.updateGossip()
		}
		c.flushResults()
		c.sendBundles()
		c.releaseIfDrained(c.st)
		c.publishStatus()
	}
}

func (c *Client) handleSession(e sessionEvent) {
	o := e.origin()
	s := c.sessionOf(o.from)
	if s == nil {
		// A session the admin RPC stopped, still delivering.
		switch e := e.(type) {
		case liveEvent:
			e.close(reasonControl)
		case batchesEvent:
			metrics.batchRx.WithLabelValues("stale").Add(float64(len(e.batches)))
		}
		return
	}
	switch e := e.(type) {
	case attemptEvent:
		s.state = stateConnecting
		if e.authenticating {
			s.state = stateAuthenticating
		}
		return
	case liveEvent:
		if s.conn != nil {
			c.dropConn(s)
		}
		s.conn = &connState{id: o.conn, outbound: e.outbound, close: e.close, standby: e.standby}
		s.state = stateLive
		c.refreshActive()
		return
	case closedEvent:
		s.state = stateDisconnected
		if s.conn != nil && s.conn.id == o.conn {
			c.dropConn(s)
			c.refreshActive()
		}
		return
	}
	if s.conn == nil || s.conn.id != o.conn {
		if b, ok := e.(batchesEvent); ok {
			metrics.batchRx.WithLabelValues("stale").Add(float64(len(b.batches)))
		}
		return
	}
	switch e := e.(type) {
	case heartbeatEvent:
		if e.standby != s.conn.standby {
			mlog.Log.Infof("Yuca: the %s builder %s says it is %s", s.name(), s.builder.URL, standbyName(e.standby))
		}
		s.conn.standby = e.standby
		c.refreshActive()
	case configEvent:
		if tpu, ok := builderTPU(e.config); ok {
			s.conn.tpu = &tpu
		} else {
			mlog.Log.Warnf("Yuca: the %s builder's config has no usable TPU: tpu=%v tpu_fwd=%v", s.name(), e.config.GetTpuSock(), e.config.GetTpuFwdSock())
		}
		s.conn.shreds = shredReceivers(e.config)
		s.conn.configured = true
		s.state = stateHealthy
		c.refreshActive()
	case batchesEvent:
		for _, b := range e.batches {
			c.handleBatch(b)
		}
	case bundleStreamEvent:
		s.conn.bundleStreams[e.stream.index] = e.stream
	}
}

func standbyName(standby bool) string {
	if standby {
		return "standby"
	}
	return "active"
}

// dropConn forgets s's connection; the results waiting for it are lost.
func (c *Client) dropConn(s *builderSession) {
	if n := len(s.conn.results); n > 0 {
		metrics.resultDropped.WithLabelValues("session_closed").Add(float64(n))
	}
	s.conn = nil
}

// connOf is the live connection id, or nil.
func (c *Client) connOf(id uint64) *connState {
	for _, s := range c.sessions {
		if s.conn != nil && s.conn.id == id {
			return s.conn
		}
	}
	return nil
}

// activeConn is the active builder's connection, or nil.
func (c *Client) activeConn() *connState {
	a := c.active.Load()
	if a == nil {
		return nil
	}
	if conn := c.sessions[a.index].conn; conn != nil && conn.id == a.conn {
		return conn
	}
	return nil
}

// pickActive is the builder that should be active: the first whose builder
// took the proof, sent a config with a usable TPU on this connection, and is
// not on standby, while the client is enabled and the Block Engine has
// reported the block builder the crank names. both: the other builder would
// be too.
func (c *Client) pickActive() (next *builderSession, both bool) {
	if !c.enabled || !c.hasBlockBuilder() {
		return nil, false
	}
	for _, s := range c.sessions {
		if s.conn == nil || !s.conn.configured || s.conn.standby || s.conn.tpu == nil {
			continue
		}
		if next != nil {
			return next, true
		}
		next = s
	}
	return next, false
}

// activeStale reports whether the active builder is not the one pickActive
// picks.
func (c *Client) activeStale() bool {
	next, _ := c.pickActive()
	a := c.active.Load()
	if next == nil || a == nil {
		return (next == nil) != (a == nil)
	}
	return next.conn.id != a.conn
}

// hasBlockBuilder reports whether the Block Engine has reported a block
// builder, logging when that changes.
func (c *Client) hasBlockBuilder() bool {
	reported := false
	if c.cfg.Jito != nil {
		_, reported = c.cfg.Jito.FeeInfo()
	}
	if !c.blockBuilderChecked || reported != c.blockBuilder {
		c.blockBuilder, c.blockBuilderChecked = reported, true
		setGauge(metrics.blockBuilderReported, reported)
		if reported {
			mlog.Log.Infof("Yuca: the Block Engine reported a block builder")
		} else {
			mlog.Log.Warnf("Yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block")
		}
	}
	return reported
}

// refreshActive publishes the builder pickActive picks. When the active
// builder goes away or is replaced, the slot under way and the batches
// waiting for later slots are handed back to this validator as on a loss; a
// builder that becomes active builds from the next slot. Every switch from
// one builder to the other is counted, through a time with none included.
func (c *Client) refreshActive() {
	next, both := c.pickActive()
	if both && !c.bothActive {
		metrics.bothActive.Inc()
		mlog.Log.Warnf("Yuca: both builders say they build; building with the primary")
	}
	c.bothActive = both
	prev := c.active.Load()
	if next == nil {
		if prev != nil {
			c.active.Store(nil)
			mlog.Log.Warnf("Yuca: the %s builder no longer builds; no active builder", builderNames[prev.index])
			metrics.healthyChange.WithLabelValues("down").Inc()
			setGauge(metrics.healthy, false)
			metrics.shredReceivers.Set(0)
			c.setReceivers()
			c.handBack(c.st, true)
			c.retireWaiting()
			if c.cfg.Jito != nil {
				c.cfg.Jito.Release()
			}
		}
		c.updateGossip()
		return
	}
	a := &activeBuilder{conn: next.conn.id, index: next.index, shreds: next.conn.shreds}
	c.active.Store(a)
	metrics.shredReceivers.Set(float64(len(a.shreds)))
	if prev == nil || prev.conn != a.conn {
		if prev == nil {
			metrics.healthyChange.WithLabelValues("up").Inc()
			setGauge(metrics.healthy, true)
		} else {
			// The block stays with the builders, but the slot under way was
			// the one before's.
			mlog.Log.Infof("Yuca: the %s builder no longer builds", builderNames[prev.index])
			c.handBack(c.st, true)
			c.retireWaiting()
		}
		if c.lastActive >= 0 && c.lastActive != a.index {
			metrics.activeSwitch.Inc()
		}
		c.lastActive = a.index
		mlog.Log.Infof("Yuca: building with the %s builder %s, TPU %s, from the next leader slot", next.name(), next.builder.URL, next.conn.tpu.TPU)
		c.takeBlock()
	}
	c.setReceivers()
	c.updateGossip()
}

// retireWaiting drops the batches waiting for a later slot, unanswered, as
// handBack drops the ones not started.
func (c *Client) retireWaiting() {
	for _, b := range c.waiting {
		c.bufferedTxs -= len(b.txs)
		metrics.batchRx.WithLabelValues("retired").Inc()
	}
	clear(c.waiting)
	c.waiting = c.waiting[:0]
}

// updateGossip advertises the active builder's TPU, keeps the last one's for
// tpuGrace once none is active, and goes back to the local TPU then.
func (c *Client) updateGossip() {
	now := c.now()
	if conn := c.activeConn(); conn != nil {
		c.lostAt = time.Time{}
		metrics.tpuGraceNanos.Set(0)
		if c.advertised == nil || *c.advertised != *conn.tpu {
			c.advertise(conn.tpu)
		}
		return
	}
	if c.advertised == nil {
		return
	}
	if c.lostAt.IsZero() {
		c.lostAt = now
	}
	if held := now.Sub(c.lostAt); held < tpuGrace {
		metrics.tpuGraceNanos.Set(float64(held))
		return
	}
	mlog.Log.Warnf("Yuca: no active builder for %s; advertising this validator's own TPU", tpuGrace)
	metrics.tpuGraceExpired.Inc()
	metrics.tpuGraceNanos.Set(0)
	c.lostAt = time.Time{}
	c.advertise(nil)
}

func (c *Client) advertise(tpu *harmonic.TPUConfig) {
	if err := c.advert.SetRelayer(tpu); err != nil {
		mlog.Log.Warnf("Yuca: advertising the TPU: %v", err)
		return
	}
	c.advertised = tpu
	setGauge(metrics.tpuAdvert, tpu != nil)
}

// answer queues a batch's result for the connection it came on.
func (c *Client) answer(b *batch, result *typespb.AtomicTxnBatchResult) {
	conn := c.connOf(b.conn)
	if conn == nil {
		metrics.resultDropped.WithLabelValues("stale").Inc()
		return
	}
	if len(conn.results) >= maxQueuedResults {
		mlog.Log.Warnf("Yuca: %d results wait for the scheduler stream; closing the session", len(conn.results))
		metrics.resultDropped.WithLabelValues("queue_full").Inc()
		conn.close(reasonResultDropped)
		return
	}
	conn.results = append(conn.results, queuedResult{result: result, arrival: b.arrival})
}

func countResult(r *typespb.AtomicTxnBatchResult) {
	kind := "committed"
	switch r.GetNotCommitted().GetReason().(type) {
	case *typespb.NotCommitted_TransactionError:
		kind = "transaction_error"
	case *typespb.NotCommitted_SchedulingError:
		kind = "scheduling_error"
	case *typespb.NotCommitted_DeserializationError:
		kind = "deserialization"
	case *typespb.NotCommitted_GenericInvalid:
		kind = "generic"
	}
	metrics.resultSent.WithLabelValues(kind).Inc()
}

// flushResults sends each session's queued results.
func (c *Client) flushResults() {
	for _, s := range c.sessions {
		if s.conn != nil {
			c.flushConn(s.conn)
		}
	}
}

// flushConn sends conn's queued results, at most maxResultsPerMessage to a
// message, each stamped with how long its batch was here.
func (c *Client) flushConn(conn *connState) {
	for len(conn.results) > 0 {
		n := min(len(conn.results), maxResultsPerMessage)
		now := c.now()
		results := make([]*typespb.AtomicTxnBatchResult, n)
		for i, q := range conn.results[:n] {
			q.result.LeaderResidenceUs = uint32(min(max(now.Sub(q.arrival).Microseconds(), 0), int64(^uint32(0))))
			results[i] = q.result
		}
		msg := schedulerMessage(&apipb.SchedulerMessageV0{Msg: &apipb.SchedulerMessageV0_MultipleAtomicTxnBatchResult{
			MultipleAtomicTxnBatchResult: &typespb.MultipleAtomicTxnBatchResult{Results: results},
		}})
		if !trySend(conn.outbound, msg) {
			metrics.resultMessage.WithLabelValues("fail").Inc()
			return
		}
		metrics.resultMessage.WithLabelValues("ok").Inc()
		for _, r := range results {
			countResult(r)
		}
		clear(conn.results[:n])
		conn.results = conn.results[n:]
	}
}

// sendLeaderState tells the builder about the slot it builds.
func (c *Client) sendLeaderState() {
	st := c.st
	if st == nil || st.done || st.stopped {
		return
	}
	conn := c.connOf(st.owner)
	if conn == nil {
		return
	}
	state := leaderState{
		slot:        st.slot,
		cuRemaining: uint32(min(st.bank.BlockCostRemaining(), uint64(^uint32(0)))),
		parentSlot:  st.parentSlot,
		parentID:    st.parentID,
		end:         st.end,
	}
	c.leader.poll(state, c.now(), func(msg *typespb.LeaderState) bool {
		return trySend(conn.outbound, schedulerMessage(&apipb.SchedulerMessageV0{
			Msg: &apipb.SchedulerMessageV0_LeaderState{LeaderState: msg},
		}))
	})
}
