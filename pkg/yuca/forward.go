package yuca

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/jito"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	apipb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/api"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// BundleTeeCapacity is the Block Engine bundles waiting for the client;
	// the Block Engine stream drops a bundle rather than wait for room.
	BundleTeeCapacity = 1024
	// MaxBundleStreams bounds the ForwardBundles streams of a session.
	MaxBundleStreams = 4
	// maxBundlesQueued bounds the Block Engine bundles waiting for a stream
	// with room; the oldest goes when a new one finds it full.
	maxBundlesQueued = 256
)

var bundleStreamNames = [MaxBundleStreams]string{"0", "1", "2", "3"}

// bundleStream is one ForwardBundles stream of a live session. The client
// writes a bundle to it only when it has room for one now.
type bundleStream struct {
	index int
	ch    chan *apipb.ForwardBundlesMessage
	// ended is set once the stream is gone, so the client stops writing to
	// it before the session tells it.
	ended atomic.Bool
}

// forwardBundles keeps ForwardBundles stream index of a live connection open:
// opened with the proof of the connection's scheduler stream, opened again
// bundleStreamReopen after it ends, until the connection ends.
func (s *session) forwardBundles(ctx context.Context, conn uint64, index int, client apipb.YucaApiClient, proof *typespb.AuthProof) {
	for {
		s.runBundleStream(ctx, conn, index, client, proof)
		if ctx.Err() != nil {
			return
		}
		metrics.bundleStreamEnded.WithLabelValues(bundleStreamNames[index]).Inc()
		timer := time.NewTimer(bundleStreamReopen)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *session) runBundleStream(parent context.Context, conn uint64, index int, client apipb.YucaApiClient, proof *typespb.AuthProof) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stream, err := client.ForwardBundles(ctx)
	if err == nil {
		err = stream.Send(&apipb.ForwardBundlesMessage{Msg: &apipb.ForwardBundlesMessage_AuthProof{AuthProof: proof}})
	}
	if err != nil {
		if parent.Err() == nil {
			mlog.Log.Warnf("Yuca: bundle stream %d to %s: %v", index, s.target, err)
		}
		return
	}
	metrics.bundleStreamOpened.WithLabelValues(bundleStreamNames[index]).Inc()
	bs := &bundleStream{index: index, ch: make(chan *apipb.ForwardBundlesMessage, 1)}
	defer bs.ended.Store(true)
	s.emit(ctx, bundleStreamEvent{eventOrigin: s.at(conn), stream: bs})
	// The builder ends the stream with its ack, or fails it, at any time.
	ended := make(chan error, 1)
	go func() {
		var ack apipb.ForwardBundlesAck
		err := stream.RecvMsg(&ack)
		if err == nil {
			mlog.Log.Infof("Yuca: %s ended bundle stream %d after %d bundles", s.target, index, ack.GetBundlesReceived())
		}
		ended <- err
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-ended:
			if err != nil && parent.Err() == nil {
				mlog.Log.Warnf("Yuca: bundle stream %d to %s ended: %v", index, s.target, err)
			}
			return
		case msg := <-bs.ch:
			if stream.Send(msg) != nil {
				// RecvMsg reports why; the bundle is lost with the stream.
				return
			}
		}
	}
}

// forwardedBundle is a Block Engine bundle as the builder takes it on
// ForwardBundles: every packet atomic, none a vote, tagged with the block
// builder and commission the Block Engine last reported. It is refused, as
// malformed, with no packet or over five, a discarded or empty one, or one
// over its version's size.
func forwardedBundle(b *bundlepb.BundleUuid, id uint64, fee harmonic.FeeInfo) (*typespb.ForwardedBundle, bool) {
	packets := b.GetBundle().GetPackets()
	if len(packets) == 0 || len(packets) > jito.MaxBundleTransactions {
		return nil, false
	}
	out := make([]*typespb.Packet, len(packets))
	for i, p := range packets {
		data := p.GetData()
		if len(data) == 0 || p.GetMeta().GetFlags().GetDiscard() {
			return nil, false
		}
		limit := txverify.MaxLegacyTransactionSize
		if data[0] == jito.V1Prefix {
			limit = solana.MaxTransactionSizeV1
		}
		if len(data) > limit {
			return nil, false
		}
		out[i] = &typespb.Packet{Data: data, Meta: &typespb.Meta{
			Size:  uint64(len(data)),
			Flags: &typespb.PacketFlags{RevertOnError: true},
		}}
	}
	return &typespb.ForwardedBundle{
		Packets:  out,
		BundleId: id,
		// The Block Engine reports at most 100.
		Commission:       uint32(min(fee.Commission, uint64(^uint32(0)))),
		CommissionPubkey: fee.Pubkey.String(),
	}, true
}

// onBundle queues a Block Engine bundle for the active builder. The queue
// goes to whichever builder is active when it is sent.
func (c *Client) onBundle(b *bundlepb.BundleUuid) {
	var fee harmonic.FeeInfo
	if c.cfg.Jito != nil {
		fee, _ = c.cfg.Jito.FeeInfo()
	}
	bundle, ok := forwardedBundle(b, c.nextBundleID, fee)
	if !ok {
		metrics.bundleDropped.WithLabelValues("malformed").Inc()
		return
	}
	c.nextBundleID++
	if c.activeConn() == nil {
		metrics.bundleDropped.WithLabelValues("no_session").Inc()
		return
	}
	if len(c.bundles) == maxBundlesQueued {
		c.bundles[0] = nil
		c.bundles = c.bundles[1:]
		c.bundleFull = 0
		metrics.bundleDropped.WithLabelValues("queue_full").Inc()
	}
	c.bundles = append(c.bundles, bundle)
}

// sendBundles writes the queue in order to the active builder's bundle
// streams, the head each time on the next stream, round robin, with room for
// it now. A full stream is skipped, counted once per bundle; one that ended
// is forgotten until the session opens it again.
func (c *Client) sendBundles() {
	conn := c.activeConn()
	if len(c.bundles) == 0 || conn == nil {
		return
	}
	streams := &conn.bundleStreams
next:
	for len(c.bundles) > 0 {
		for k := range MaxBundleStreams {
			index := (conn.bundleNext + k) % MaxBundleStreams
			bs := streams[index]
			if bs == nil {
				continue
			}
			if bs.ended.Load() {
				streams[index] = nil
				continue
			}
			msg := &apipb.ForwardBundlesMessage{Msg: &apipb.ForwardBundlesMessage_ForwardedBundle{ForwardedBundle: c.bundles[0]}}
			select {
			case bs.ch <- msg:
				metrics.bundleSent.WithLabelValues(bundleStreamNames[index]).Inc()
				c.bundles[0] = nil
				c.bundles = c.bundles[1:]
				c.bundleFull = 0
				conn.bundleNext = index + 1
				continue next
			default:
				if c.bundleFull&(1<<index) == 0 {
					c.bundleFull |= 1 << index
					metrics.bundleStreamFull.WithLabelValues(bundleStreamNames[index]).Inc()
				}
			}
		}
		return
	}
}
