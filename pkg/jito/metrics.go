package jito

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// metrics are the Block Engine session's and the bundle stage's Prometheus
// series. Names follow jito-solana's block engine and bundle stage stats, and
// the Firedancer bundle tile's crank results, where the meaning is the same.
// The bundles around a Yuca builder's ownership of the block use the
// Firedancer yucacl name, so one dashboard reads both clients.
var metrics = struct {
	connected       prometheus.Gauge
	sessions        prometheus.Counter
	resets          prometheus.Counter
	feeInfo         *prometheus.CounterVec
	blockBuilder    prometheus.Gauge
	bundles         prometheus.Counter
	bundlePackets   prometheus.Counter
	packets         prometheus.Counter
	packetsDropped  *prometheus.CounterVec
	teeDropped      prometheus.Counter
	intakeDropped   prometheus.Counter
	bundleStage     *prometheus.CounterVec
	bundlesQueued   prometheus.Gauge
	crank           *prometheus.CounterVec
	yucaBlockEngine *prometheus.CounterVec
}{
	connected:       gauge("jito_block_engine_connected", "1 while the Block Engine session is authenticated with its bundle and packet streams up"),
	sessions:        counter("jito_block_engine_sessions", "Block Engine sessions authenticated"),
	resets:          counter("jito_block_engine_resets", "Block Engine sessions that ended and are redone"),
	feeInfo:         counterVec("jito_block_engine_fee_info", "GetBlockBuilderFeeInfo calls, by outcome", "outcome"),
	blockBuilder:    gauge("jito_block_builder_reported", "1 once the Block Engine reported a block builder, which the tip crank names"),
	bundles:         counter("jito_block_engine_num_bundles", "Bundles received from the Block Engine"),
	bundlePackets:   counter("jito_block_engine_num_bundle_packets", "Packets of the bundles received from the Block Engine"),
	packets:         counter("jito_block_engine_num_packets", "Packets received from the Block Engine for the TPU"),
	packetsDropped:  counterVec("jito_block_engine_packets_dropped", "Block Engine packets not given to the TPU, by why", "reason"),
	teeDropped:      counter("jito_block_engine_num_yuca_tee_dropped", "Bundles not copied to the Yuca client because its queue was full"),
	intakeDropped:   counter("jito_bundle_stage_intake_dropped", "Messages of bundles dropped because the bundle stage's intake was full"),
	bundleStage:     counterVec("jito_bundle_stage_bundles", "Bundles in the bundle stage, by what became of them", "outcome"),
	bundlesQueued:   gauge("jito_bundle_stage_queued", "Bundles queued in the bundle stage"),
	crank:           counterVec("jito_bundle_crank_attempted", "Times the tip state was checked before a slot's first bundle or builder batch, by outcome", "result"),
	yucaBlockEngine: counterVec("yucacl_block_engine_bundle", "Block Engine bundles around the Yuca builder's ownership of the block, by what became of them", "yucacl_block_engine_bundle"),
}

func gauge(name, help string) prometheus.Gauge {
	return promauto.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
}

func counter(name, help string) prometheus.Counter {
	return promauto.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
}

func counterVec(name, help, label string) *prometheus.CounterVec {
	return promauto.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{label})
}

func setGauge(g prometheus.Gauge, on bool) {
	value := 0.0
	if on {
		value = 1
	}
	g.Set(value)
}
