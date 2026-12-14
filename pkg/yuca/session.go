package yuca

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/Overclock-Validator/mithril/pkg/version"
	apipb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/api"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	heartbeatInterval = 5 * time.Second
	configInterval    = 5 * time.Second
	// requestTimeout bounds a unary call's answer.
	requestTimeout = 5 * time.Second
	// silenceTimeout without a BuilderHeartBeat ends the connection. It runs
	// from the connect on, so the connect, the handshake and the proof get it
	// too.
	silenceTimeout = 6 * time.Second
	// schedulerStreamCapacity holds the messages waiting for the scheduler
	// stream: heartbeats, pongs, leader states and results.
	schedulerStreamCapacity = 1024
	// eventCapacity holds the events waiting for the client; a full queue
	// holds up the builder's stream.
	eventCapacity = 4096
	// bundleStreamReopen: a ForwardBundles stream that ended opens again this
	// long after, the session going on.
	bundleStreamReopen = time.Second
	// A reconnect waits [1/2, 1) of backoffBase, doubled per failure up to
	// 2^backoffLgMax times.
	backoffBase  = 250 * time.Millisecond
	backoffLgMax = 2
)

// disconnectReason is why a connection ended. It is also the cancel cause
// that ends one.
type disconnectReason int

const (
	// reasonConnectFail: the TCP connect or the HTTP/2 handshake failed.
	reasonConnectFail disconnectReason = iota
	// reasonIO: the connection broke.
	reasonIO
	// reasonSilence: no BuilderHeartBeat for silenceTimeout.
	reasonSilence
	// reasonTimeout: a unary call got no answer in requestTimeout.
	reasonTimeout
	// reasonAuthFail: the challenge or the proof was refused.
	reasonAuthFail
	// reasonStreamEnd: the builder ended the live session.
	reasonStreamEnd
	// reasonKeyswitch: the validator identity switched.
	reasonKeyswitch
	// reasonResultDropped: a result was dropped with the scheduler stream up
	// but full, so the builder would never learn the batch's outcome.
	reasonResultDropped
	// reasonControl: the admin RPC disabled the client or set the builder's
	// address.
	reasonControl
)

var reasonNames = [...]string{"connect_fail", "io", "silence", "timeout", "auth_fail", "stream_end", "keyswitch", "result_dropped", "control"}

func (r disconnectReason) String() string { return reasonNames[r] }
func (r disconnectReason) Error() string  { return r.String() }

// sessionEvent is what a session reports to the client: one of
// attemptEvent, liveEvent, heartbeatEvent, configEvent, batchesEvent,
// bundleStreamEvent and closedEvent.
type sessionEvent interface{ origin() eventOrigin }

// eventOrigin is the session an event comes from and its connection. A
// session replaced by the admin RPC may still deliver an event or two; the
// client knows them by from.
type eventOrigin struct {
	from *session
	conn uint64
}

func (o eventOrigin) origin() eventOrigin { return o }

// attemptEvent: the connection is being made, or is made and authenticating.
type attemptEvent struct {
	eventOrigin
	authenticating bool
}

// liveEvent is the builder's first heartbeat: it took the proof. outbound
// takes the scheduler messages and close ends the connection with a reason.
type liveEvent struct {
	eventOrigin
	standby  bool
	outbound chan<- *apipb.SchedulerMessage
	close    context.CancelCauseFunc
}

type heartbeatEvent struct {
	eventOrigin
	standby bool
}

type configEvent struct {
	eventOrigin
	config *typespb.YucaConfig
}

type batchesEvent struct {
	eventOrigin
	batches []*batch
}

type closedEvent struct {
	eventOrigin
	reason disconnectReason
}

// bundleStreamEvent: a ForwardBundles stream of the connection opened.
type bundleStreamEvent struct {
	eventOrigin
	stream *bundleStream
}

// session keeps one connection to the builder: connect, GetAuthChallenge,
// the proof signed by the validator identity, InitSchedulerStream opened with
// it and, once the builder's first BuilderHeartBeat says it took the proof, a
// ValidatorHeartBeat every 5 s, a Pong for each Ping, GetBuilderConfig every
// 5 s and its ForwardBundles streams. A connection that ends is redone after a
// backoff, at once after a switch of identity.
type session struct {
	// name is the builder's role, primary or secondary.
	name          string
	target        string
	identity      *identity.Holder
	txV1Enabled   sigverify.TxV1Enabled
	bundleStreams int
	events        chan<- sessionEvent
	// nextConn numbers the connections of every session, so a connection id
	// names one connection of one builder.
	nextConn *atomic.Uint64
	swapped  chan struct{}
}

func newSession(name, target string, holder *identity.Holder, txV1Enabled sigverify.TxV1Enabled, bundleStreams int,
	events chan<- sessionEvent, nextConn *atomic.Uint64,
) *session {
	return &session{name: name, target: target, identity: holder, txV1Enabled: txV1Enabled, bundleStreams: bundleStreams,
		events: events, nextConn: nextConn, swapped: make(chan struct{}, 1)}
}

func (s *session) at(conn uint64) eventOrigin { return eventOrigin{from: s, conn: conn} }

// run keeps connecting until ctx ends.
func (s *session) run(ctx context.Context) {
	unsubscribe := s.identity.OnSwap(func(_, _ *identity.Keypair) {
		select {
		case s.swapped <- struct{}{}:
		default:
		}
	})
	defer unsubscribe()
	backoffLg := 0
	for {
		conn := s.nextConn.Add(1)
		reason, wasLive := s.connect(ctx, conn)
		if ctx.Err() != nil {
			return
		}
		metrics.disconnect.WithLabelValues(s.name).Inc()
		metrics.disconnectReason.WithLabelValues(reason.String()).Inc()
		s.emit(ctx, closedEvent{eventOrigin: s.at(conn), reason: reason})
		if wasLive {
			backoffLg = 0
		}
		if reason == reasonKeyswitch {
			mlog.Log.Infof("Yuca: disconnected from the %s builder %s: %s, reconnecting", s.name, s.target, reason)
			continue
		}
		wait := backoffBase << backoffLg
		wait = wait/2 + rand.N(wait/2)
		backoffLg = min(backoffLg+1, backoffLgMax)
		mlog.Log.Warnf("Yuca: disconnected from the %s builder %s: %s; reconnecting in %s", s.name, s.target, reason, wait)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.swapped:
			// A new identity is no failure: connect with it at once.
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *session) emit(ctx context.Context, e sessionEvent) {
	select {
	case s.events <- e:
	case <-ctx.Done():
	}
}

// deadline is when a unary call started now expires, and the reason if it
// does: the request timeout or, sooner, the silence.
func deadline(silence time.Time) (time.Time, disconnectReason) {
	if at := time.Now().Add(requestTimeout); at.Before(silence) {
		return at, reasonTimeout
	}
	return silence, reasonSilence
}

// callFailure classifies a failed call: a broken connection, the call's own
// deadline, the connection ended by its context, or else refused.
func callFailure(ctx context.Context, err error, expired, refused disconnectReason) disconnectReason {
	if cause, ok := context.Cause(ctx).(disconnectReason); ok {
		return cause
	}
	switch status.Code(err) {
	case codes.Unavailable:
		return reasonIO
	case codes.DeadlineExceeded:
		return expired
	}
	return refused
}

// connect runs one connection and returns why it ended, and whether it went
// live.
func (s *session) connect(parent context.Context, conn uint64) (disconnectReason, bool) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	silence := time.Now().Add(silenceTimeout)
	// A switch before this connection started is this connection's identity.
	select {
	case <-s.swapped:
	default:
	}
	key := s.identity.Current()
	s.emit(ctx, attemptEvent{eventOrigin: s.at(conn)})

	cc, err := grpc.NewClient("passthrough:///"+s.target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUserAgent("mithril/"+version.Semver()))
	if err != nil {
		mlog.Log.Warnf("Yuca: builder %s: %v", s.target, err)
		return reasonConnectFail, false
	}
	defer cc.Close()
	if reason, ok := waitReady(ctx, cc, silence); !ok {
		return reason, false
	}
	metrics.connect.WithLabelValues(s.name).Inc()
	defer func() {
		// A connection the admin RPC closed is counted here: run counts
		// nothing once its context ended.
		if errors.Is(context.Cause(parent), errStopped) {
			metrics.disconnect.WithLabelValues(s.name).Inc()
			metrics.disconnectReason.WithLabelValues(reasonControl.String()).Inc()
		}
	}()
	s.emit(ctx, attemptEvent{eventOrigin: s.at(conn), authenticating: true})
	client := apipb.NewYucaApiClient(cc)

	// One challenge per attempt: the builder spends it on the first proof
	// that names it.
	at, expired := deadline(silence)
	callCtx, callCancel := context.WithDeadline(ctx, at)
	challenge, err := client.GetAuthChallenge(callCtx, &apipb.AuthChallengeRequest{})
	callCancel()
	if err != nil {
		mlog.Log.Warnf("Yuca: GetAuthChallenge to %s failed: %v", s.target, err)
		metrics.auth.WithLabelValues("fail").Inc()
		return callFailure(ctx, err, expired, reasonAuthFail), false
	}
	if s.identity.Current() != key {
		return reasonKeyswitch, false
	}
	proof, err := authProof(challenge.GetChallengeToSign(), key)
	if err != nil {
		mlog.Log.Warnf("Yuca: %s sent an unusable challenge: %v", s.target, err)
		metrics.auth.WithLabelValues("fail").Inc()
		return reasonAuthFail, false
	}
	stream, err := client.InitSchedulerStream(ctx)
	if err == nil {
		err = stream.Send(schedulerMessage(&apipb.SchedulerMessageV0{Msg: &apipb.SchedulerMessageV0_AuthProof{AuthProof: proof}}))
	}
	if err != nil {
		mlog.Log.Warnf("Yuca: %s refused the scheduler stream: %v", s.target, err)
		metrics.auth.WithLabelValues("fail").Inc()
		return callFailure(ctx, err, reasonTimeout, reasonAuthFail), false
	}
	return s.serve(ctx, cancel, conn, client, stream, proof, silence)
}

// waitReady waits for the connection to be ready, until the silence.
func waitReady(ctx context.Context, cc *grpc.ClientConn, silence time.Time) (disconnectReason, bool) {
	ctx, cancel := context.WithDeadline(ctx, silence)
	defer cancel()
	cc.Connect()
	for state := cc.GetState(); state != connectivity.Ready; state = cc.GetState() {
		if state == connectivity.TransientFailure || state == connectivity.Shutdown {
			return reasonConnectFail, false
		}
		if !cc.WaitForStateChange(ctx, state) {
			if cause, ok := context.Cause(ctx).(disconnectReason); ok {
				return cause, false
			}
			return reasonSilence, false
		}
	}
	return 0, true
}

type received struct {
	msg     *apipb.SchedulerResponse
	err     error
	arrival time.Time
}

type configAnswer struct {
	resp *apipb.ConfigResponse
	err  error
}

// serve runs an open scheduler stream until it ends.
func (s *session) serve(ctx context.Context, cancel context.CancelCauseFunc, conn uint64, client apipb.YucaApiClient,
	stream grpc.BidiStreamingClient[apipb.SchedulerMessage, apipb.SchedulerResponse], proof *typespb.AuthProof, silence time.Time,
) (disconnectReason, bool) {
	recv := make(chan received)
	go func() {
		for {
			msg, err := stream.Recv()
			select {
			case recv <- received{msg: msg, err: err, arrival: time.Now()}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	outbound := make(chan *apipb.SchedulerMessage, schedulerStreamCapacity)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-outbound:
				if stream.Send(msg) != nil {
					// Recv reports why the stream broke.
					return
				}
			}
		}
	}()

	silenceTimer := time.NewTimer(time.Until(silence))
	defer silenceTimer.Stop()
	var heartbeat, configTick <-chan time.Time
	configs := make(chan configAnswer, 1)
	configPending := false
	live := false
	verifier := &txverify.BatchVerifier{}
	sendHeartbeat := func() {
		msg := schedulerMessage(&apipb.SchedulerMessageV0{Msg: &apipb.SchedulerMessageV0_HeartBeat{
			HeartBeat: &typespb.ValidatorHeartBeat{TimeSentMicroseconds: uint64(time.Now().UnixMicro())},
		}})
		metrics.heartbeatTx.WithLabelValues(outcome(trySend(outbound, msg))).Inc()
	}
	pollConfig := func() {
		configPending = true
		go func() {
			callCtx, callCancel := context.WithTimeout(ctx, requestTimeout)
			defer callCancel()
			resp, err := client.GetBuilderConfig(callCtx, &apipb.ConfigRequest{})
			configs <- configAnswer{resp: resp, err: err}
		}()
	}

	for {
		select {
		case <-ctx.Done():
			if cause, ok := context.Cause(ctx).(disconnectReason); ok {
				return cause, live
			}
			return reasonIO, live
		case <-s.swapped:
			return reasonKeyswitch, live
		case <-silenceTimer.C:
			mlog.Log.Warnf("Yuca: no BuilderHeartBeat from %s for %s", s.target, silenceTimeout)
			return reasonSilence, live
		case <-heartbeat:
			sendHeartbeat()
		case <-configTick:
			if !configPending {
				pollConfig()
			}
		case answer := <-configs:
			configPending = false
			switch {
			case status.Code(answer.err) == codes.DeadlineExceeded && ctx.Err() == nil:
				mlog.Log.Warnf("Yuca: GetBuilderConfig to %s got no answer in %s", s.target, requestTimeout)
				metrics.configPoll.WithLabelValues("fail").Inc()
				return reasonTimeout, live
			case answer.err != nil:
				mlog.Log.Warnf("Yuca: GetBuilderConfig to %s failed: %v", s.target, answer.err)
				metrics.configPoll.WithLabelValues("fail").Inc()
				if status.Code(answer.err) == codes.Unavailable {
					return reasonIO, live
				}
			case answer.resp.GetYucaConfig() == nil:
				mlog.Log.Warnf("Yuca: %s answered GetBuilderConfig with no config", s.target)
				metrics.configPoll.WithLabelValues("fail").Inc()
			default:
				metrics.configPoll.WithLabelValues("ok").Inc()
				s.emit(ctx, configEvent{eventOrigin: s.at(conn), config: answer.resp.GetYucaConfig()})
			}
		case r := <-recv:
			if r.err != nil {
				return s.streamEnded(ctx, r.err, live), live
			}
			resp := r.msg.GetV0()
			switch {
			case resp.GetHeartBeat() != nil:
				standby := resp.GetHeartBeat().GetStandby()
				silenceTimer.Reset(silenceTimeout)
				metrics.heartbeatRx.Inc()
				if live {
					s.emit(ctx, heartbeatEvent{eventOrigin: s.at(conn), standby: standby})
					continue
				}
				live = true
				metrics.auth.WithLabelValues("ok").Inc()
				mlog.Log.Infof("Yuca: session with the %s builder %s live, standby=%t", s.name, s.target, standby)
				s.emit(ctx, liveEvent{eventOrigin: s.at(conn), standby: standby, outbound: outbound, close: cancel})
				// The first heartbeat and config poll go at once.
				sendHeartbeat()
				pollConfig()
				heartbeatTicker := time.NewTicker(heartbeatInterval)
				defer heartbeatTicker.Stop()
				configTicker := time.NewTicker(configInterval)
				defer configTicker.Stop()
				heartbeat, configTick = heartbeatTicker.C, configTicker.C
				for index := range s.bundleStreams {
					go s.forwardBundles(ctx, conn, index, client, proof)
				}
			case resp.GetPing() != nil:
				msg := schedulerMessage(&apipb.SchedulerMessageV0{Msg: &apipb.SchedulerMessageV0_Pong{
					Pong: &typespb.Pong{Id: resp.GetPing().GetId()},
				}})
				metrics.pongTx.WithLabelValues(outcome(trySend(outbound, msg))).Inc()
			case resp.GetMultipleAtomicTxnBatch() != nil:
				metrics.batchMessageRx.Inc()
				msg := resp.GetMultipleAtomicTxnBatch()
				if n := len(msg.GetBatches()); n > maxBatchesPerMessage {
					mlog.Log.Warnf("Yuca: dropping a message of %d batches from %s: over %d", n, s.target, maxBatchesPerMessage)
					metrics.msgMalformed.Inc()
					continue
				}
				s.emit(ctx, batchesEvent{eventOrigin: s.at(conn), batches: parseBatches(msg, verifier, s.txV1Enabled, conn, r.arrival)})
			default:
				metrics.msgMalformed.Inc()
			}
		}
	}
}

// streamEnded classifies the end of the scheduler stream: a broken
// connection, or the builder ending it, which before the session went live
// means it refused the proof.
func (s *session) streamEnded(ctx context.Context, err error, live bool) disconnectReason {
	refused := reasonAuthFail
	if live {
		refused = reasonStreamEnd
	}
	if !live {
		metrics.auth.WithLabelValues("fail").Inc()
	}
	if errors.Is(err, io.EOF) {
		mlog.Log.Warnf("Yuca: %s ended the scheduler stream", s.target)
		return refused
	}
	mlog.Log.Warnf("Yuca: scheduler stream with %s ended: %v", s.target, err)
	return callFailure(ctx, err, reasonTimeout, refused)
}

func schedulerMessage(msg *apipb.SchedulerMessageV0) *apipb.SchedulerMessage {
	return &apipb.SchedulerMessage{VersionedMsg: &apipb.SchedulerMessage_V0{V0: msg}}
}

func trySend(outbound chan<- *apipb.SchedulerMessage, msg *apipb.SchedulerMessage) bool {
	select {
	case outbound <- msg:
		return true
	default:
		return false
	}
}

func outcome(ok bool) string {
	if ok {
		return "ok"
	}
	return "fail"
}
