package yuca

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/adminrpc"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

// MaxBuilders: the primary and the secondary.
const MaxBuilders = 2

var builderNames = [MaxBuilders]string{"primary", "secondary"}

// errStopped ends a session the admin RPC closed: disabled, or its builder
// set again.
var errStopped = errors.New("stopped by the admin RPC")

// Builder is a builder's address.
type Builder struct {
	// URL is host:port as the operator gave it.
	URL string
	// Addr is URL resolved, IPv4.
	Addr netip.AddrPort
}

func (b Builder) String() string {
	if b.URL == b.Addr.String() {
		return b.URL
	}
	return b.URL + " (" + b.Addr.String() + ")"
}

// ParseBuilder resolves host:port to a unicast IPv4 address and a nonzero
// port. The builder speaks plaintext gRPC, so a URL with a scheme is refused.
func ParseBuilder(value string) (Builder, error) {
	value = strings.TrimSpace(value)
	if strings.Contains(value, "://") {
		return Builder{}, fmt.Errorf("builder %q: want host:port, not a URL: the builder speaks plaintext gRPC", value)
	}
	addr, err := net.ResolveTCPAddr("tcp4", value)
	if err != nil {
		return Builder{}, fmt.Errorf("builder %q: %w", value, err)
	}
	ap := addr.AddrPort()
	ip := ap.Addr().Unmap()
	if !ip.Is4() || ip.IsUnspecified() || ip.IsMulticast() || ip == netip.AddrFrom4([4]byte{255, 255, 255, 255}) || ap.Port() == 0 {
		return Builder{}, fmt.Errorf("builder %q: not a usable unicast address and port", value)
	}
	return Builder{URL: value, Addr: netip.AddrPortFrom(ip, ap.Port())}, nil
}

// CheckBuilders checks the builders a client starts with: the primary, then
// at most a secondary that is another builder.
func CheckBuilders(builders []Builder) error {
	if len(builders) == 0 || len(builders) > MaxBuilders {
		return fmt.Errorf("one or two builders expected, got %d", len(builders))
	}
	if len(builders) == 2 {
		return checkDistinct(builders[0], builders[1])
	}
	return nil
}

// checkDistinct refuses two names for one builder: it keeps one session per
// validator identity, so the two sessions would replace each other.
func checkDistinct(a, b Builder) error {
	if strings.EqualFold(a.URL, b.URL) || a.Addr == b.Addr {
		return fmt.Errorf("builders %s and %s are the same builder", a.URL, b.URL)
	}
	return nil
}

// sessionState is how far a builder session got.
type sessionState uint8

const (
	// stateDisconnected: no connection, backing off or disabled.
	stateDisconnected sessionState = iota
	// stateConnecting: TCP and HTTP/2.
	stateConnecting
	// stateAuthenticating: the challenge and the proof.
	stateAuthenticating
	// stateLive: the builder took the proof.
	stateLive
	// stateHealthy: live, and its config came on this connection.
	stateHealthy
)

var stateNames = [...]string{"disconnected", "connecting", "authenticating", "live", "healthy"}

func (s sessionState) String() string { return stateNames[s] }

// Roles of a session, as the yucacl_role gauge reports them.
const (
	roleDown = iota
	roleActive
	roleStandby
	roleIdle
)

// control is the config the admin RPC changes and Run follows, and the
// status Run publishes for it.
type control struct {
	mu       sync.Mutex
	enabled  bool
	builders []Builder
	// updates counts, by builder, the times the admin RPC set it: its session
	// reconnects on each, to the same address included.
	updates [MaxBuilders]uint64
	// changed wakes Run after a change.
	changed chan struct{}
	status  atomic.Pointer[runStatus]
}

// controlConfig is a copy of the config. builders is never written once
// published, so a copy shares it.
type controlConfig struct {
	enabled  bool
	builders []Builder
	updates  [MaxBuilders]uint64
}

func (ctl *control) config() controlConfig {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	return controlConfig{enabled: ctl.enabled, builders: ctl.builders, updates: ctl.updates}
}

// update applies the whole change or none of it: enable, if set, and, if b is
// set, builder index's address. Index 1 with one builder adds the secondary.
func (ctl *control) update(enable *bool, index int, b *Builder) (controlConfig, error) {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()
	if b != nil {
		if index < 0 || index >= MaxBuilders || index > len(ctl.builders) {
			return controlConfig{}, fmt.Errorf("builder %d out of range: 0 is the primary, 1 the secondary", index)
		}
		for i, other := range ctl.builders {
			if i != index {
				if err := checkDistinct(other, *b); err != nil {
					return controlConfig{}, err
				}
			}
		}
		builders := slices.Clone(ctl.builders)
		if index == len(builders) {
			builders = append(builders, *b)
		} else {
			builders[index] = *b
		}
		ctl.builders = builders
		ctl.updates[index]++
	}
	if enable != nil {
		ctl.enabled = *enable
	}
	select {
	case ctl.changed <- struct{}{}:
	default:
	}
	return controlConfig{enabled: ctl.enabled, builders: ctl.builders, updates: ctl.updates}, nil
}

// runStatus is what Run publishes for the admin RPC.
type runStatus struct {
	sessions [MaxBuilders]sessionStatus
	// active is the index of the active builder, -1 for none.
	active int
	// tpu and tpuForwards are the QUIC sockets gossip advertises; zero if
	// unknown.
	tpu, tpuForwards netip.AddrPort
}

type sessionStatus struct {
	state   sessionState
	standby bool
	role    int
}

// builderSession is one builder of the config, the primary or the secondary,
// and its session while the client is enabled. It belongs to Run.
type builderSession struct {
	index   int
	builder Builder
	updates uint64
	// runner keeps connecting to the builder; nil while disabled. stop ends
	// it.
	runner *session
	stop   context.CancelCauseFunc
	state  sessionState
	// conn is the live connection, or nil.
	conn *connState
}

func (s *builderSession) name() string { return builderNames[s.index] }

// YucaConfig reports the client for getYucaConfig.
func (c *Client) YucaConfig() adminrpc.YucaInfo {
	return c.info(c.control.config())
}

// SetYucaConfig is setYucaConfig: enable, if set, and, if url is not empty,
// builder index's address. Run applies it at once, mid-slot included, with
// the rules of a builder switch: a builder that goes away hands the slot
// under way back to this validator.
func (c *Client) SetYucaConfig(enable *bool, index int, url string) (adminrpc.YucaInfo, error) {
	var builder *Builder
	if url != "" {
		b, err := ParseBuilder(url)
		if err != nil {
			return adminrpc.YucaInfo{}, err
		}
		builder = &b
	}
	cfg, err := c.control.update(enable, index, builder)
	if err != nil {
		return adminrpc.YucaInfo{}, err
	}
	mlog.Log.Infof("Yuca config updated: enabled=%t builders=%v", cfg.enabled, cfg.builders)
	return c.info(cfg), nil
}

// info is cfg with the status Run published last, which may not show cfg
// yet.
func (c *Client) info(cfg controlConfig) adminrpc.YucaInfo {
	status := c.control.status.Load()
	info := adminrpc.YucaInfo{Enabled: cfg.enabled, Builders: []adminrpc.YucaBuilderInfo{}, BundleStreams: c.bundleStreams}
	for i, b := range cfg.builders {
		builder := adminrpc.YucaBuilderInfo{URL: b.URL, Addr: b.Addr.String(), State: stateDisconnected.String()}
		if status != nil {
			builder.State = status.sessions[i].state.String()
			builder.Standby = status.sessions[i].standby
		}
		info.Builders = append(info.Builders, builder)
	}
	if status == nil {
		return info
	}
	if status.active >= 0 {
		active := status.active
		info.Active = &active
	}
	addr := func(ap netip.AddrPort) *string {
		if !ap.IsValid() {
			return nil
		}
		s := ap.String()
		return &s
	}
	info.TPU, info.TPUForwards = addr(status.tpu), addr(status.tpuForwards)
	return info
}

// followConfig brings the sessions to the config: a builder set (moved, added
// or the same address again) closes its session and connects at once;
// disabling closes both and drops what they are owed and the bundles
// waiting, and gossip goes back to the local TPU at once; enabling connects
// both at once.
func (c *Client) followConfig() {
	cfg := c.control.config()
	if !cfg.enabled && c.enabled {
		// First, so closing one session never makes the other active.
		c.enabled = false
		for _, s := range c.sessions {
			c.stopRunner(s)
		}
		if n := len(c.bundles); n > 0 {
			metrics.bundleDropped.WithLabelValues("no_session").Add(float64(n))
			clear(c.bundles)
			c.bundles = c.bundles[:0]
			c.bundleFull = 0
		}
		mlog.Log.Infof("Yuca: disabled; the block and the TPU are this validator's own")
	}
	for i, b := range cfg.builders {
		if i == len(c.sessions) {
			s := &builderSession{index: i, builder: b, updates: cfg.updates[i]}
			c.sessions = append(c.sessions, s)
			mlog.Log.Infof("Yuca: %s builder %s", s.name(), b)
			if c.enabled {
				c.startRunner(s)
			}
			continue
		}
		s := c.sessions[i]
		if s.updates == cfg.updates[i] {
			continue
		}
		mlog.Log.Infof("Yuca: %s builder set to %s, reconnecting", s.name(), b)
		c.stopRunner(s)
		s.builder, s.updates = b, cfg.updates[i]
		if c.enabled {
			c.startRunner(s)
		}
	}
	if cfg.enabled && !c.enabled {
		c.enabled = true
		for _, s := range c.sessions {
			c.startRunner(s)
		}
		mlog.Log.Infof("Yuca: enabled, connecting")
	}
	setGauge(metrics.enabled, c.enabled)
	c.refreshActive()
	if !c.enabled && c.advertised != nil {
		// No grace: the operator took the builders out.
		c.lostAt = time.Time{}
		c.advertise(nil)
		metrics.tpuGraceNanos.Set(0)
	}
}

// startRunner connects s.
func (c *Client) startRunner(s *builderSession) {
	ctx, cancel := context.WithCancelCause(c.runCtx)
	r := newSession(s.name(), s.builder.Addr.String(), c.cfg.Identity, c.cfg.TxV1Enabled, c.bundleStreams, c.events, &c.nextConn)
	s.runner, s.stop, s.state = r, cancel, stateConnecting
	c.runners.Go(func() { r.run(ctx) })
}

// stopRunner closes s's session; the runner counts the disconnect. What its
// connection is owed is dropped; the caller refreshes the active builder.
func (c *Client) stopRunner(s *builderSession) {
	if s.runner == nil {
		return
	}
	s.stop(errStopped)
	s.runner, s.stop, s.state = nil, nil, stateDisconnected
	if s.conn != nil {
		c.dropConn(s)
	}
}

// sessionOf is the builder session r runs for, nil for a runner stopped.
func (c *Client) sessionOf(r *session) *builderSession {
	for _, s := range c.sessions {
		if s.runner == r {
			return s
		}
	}
	return nil
}

// publishStatus publishes the sessions' state and roles, the active builder
// and the TPU gossip advertises, when they change.
func (c *Client) publishStatus() {
	st := runStatus{active: -1}
	if a := c.active.Load(); a != nil {
		st.active = a.index
	}
	for i, s := range c.sessions {
		ss := sessionStatus{state: s.state, standby: s.conn != nil && s.conn.standby, role: roleDown}
		switch {
		case s.state != stateHealthy:
		case i == st.active:
			ss.role = roleActive
		case ss.standby:
			ss.role = roleStandby
		default:
			ss.role = roleIdle
		}
		st.sessions[i] = ss
	}
	tpu := c.cfg.LocalTPU
	if c.advertised != nil {
		tpu = c.advertised.Sockets()
	}
	if tpu.QUIC != nil {
		st.tpu = tpu.QUIC.AddrPort()
	}
	if tpu.ForwardsQUIC != nil {
		st.tpuForwards = tpu.ForwardsQUIC.AddrPort()
	}
	if prev := c.control.status.Load(); prev != nil && *prev == st {
		return
	}
	c.control.status.Store(&st)
	for i, ss := range st.sessions {
		metrics.state.WithLabelValues(builderNames[i]).Set(float64(ss.state))
		metrics.role.WithLabelValues(builderNames[i]).Set(float64(ss.role))
	}
}
