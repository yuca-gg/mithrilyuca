package yuca

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// metrics are the client's Prometheus series. Names and labels follow the
// Firedancer yucacl tile's (yucacl_<metric>{yucacl_<enum>="<value>"}) where
// the meaning is the same, so one dashboard reads both clients. They live in
// the default registry, which the metrics server exports.
var metrics = struct {
	enabled          prometheus.Gauge
	healthy          prometheus.Gauge
	blockOwned       prometheus.Gauge
	tpuAdvert        prometheus.Gauge
	tpuGraceExpired  prometheus.Counter
	tpuGraceNanos    prometheus.Gauge
	shredReceivers   prometheus.Gauge
	state            *prometheus.GaugeVec
	role             *prometheus.GaugeVec
	activeSwitch     prometheus.Counter
	bothActive       prometheus.Counter
	connect          *prometheus.CounterVec
	disconnect       *prometheus.CounterVec
	disconnectReason *prometheus.CounterVec
	auth             *prometheus.CounterVec
	heartbeatTx      *prometheus.CounterVec
	heartbeatRx      prometheus.Counter
	pongTx           *prometheus.CounterVec
	configPoll       *prometheus.CounterVec
	healthyChange    *prometheus.CounterVec
	msgMalformed     prometheus.Counter
	leaderState      *prometheus.CounterVec
	batchMessageRx   prometheus.Counter
	batchRx          *prometheus.CounterVec
	txnPublished     prometheus.Counter
	resultSent       *prometheus.CounterVec
	resultDropped    *prometheus.CounterVec
	resultMessage    *prometheus.CounterVec
	slotsOwned       *prometheus.CounterVec
	maxParallel      prometheus.Histogram

	bundleTile           prometheus.Gauge
	blockBuilderReported prometheus.Gauge
	bundleStreamOpened   *prometheus.CounterVec
	bundleStreamEnded    *prometheus.CounterVec
	bundleSent           *prometheus.CounterVec
	bundleStreamFull     *prometheus.CounterVec
	bundleDropped        *prometheus.CounterVec
}{
	enabled:         gauge("yucacl_enabled", "1 while the Yuca client runs and is not disabled by the admin RPC"),
	healthy:         gauge("yucacl_healthy", "1 while a builder is active"),
	blockOwned:      gauge("yucacl_block_owned", "1 while the builder owns this validator's leader slots"),
	tpuAdvert:       gauge("yucacl_tpu_advert", "1 while gossip advertises the builder's TPU"),
	tpuGraceExpired: counter("yucacl_tpu_grace_expired", "Times gossip went back to the local TPU after no builder was active for the grace period"),
	tpuGraceNanos:   gauge("yucacl_tpu_grace_nanos", "Time gossip has kept the last active builder's TPU with no builder active, in nanoseconds; 0 otherwise"),
	shredReceivers:  gauge("yucacl_shred_receivers", "Shred receivers of the active builder, which leader shreds go to"),
	state: promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "yucacl_state",
		Help: "State of each builder session: 0 disconnected, 1 connecting, 2 authenticating, 3 live, 4 healthy",
	}, []string{"yucacl_session"}),
	role: promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "yucacl_role",
		Help: "Role of each builder session: 0 down, 1 active, 2 standby, 3 idle",
	}, []string{"yucacl_session"}),
	activeSwitch:     counter("yucacl_active_switch", "Times the active builder became the other one, through a time with none active included"),
	bothActive:       counter("yucacl_both_active", "Times both builders started saying they build at once; the primary builds"),
	connect:          counterVec("yucacl_connect", "Connections established to each builder", "yucacl_session"),
	disconnect:       counterVec("yucacl_disconnect", "Connections to each builder that ended", "yucacl_session"),
	disconnectReason: counterVec("yucacl_disconnect_reason", "Connections to either builder that ended, by reason", "yucacl_disconnect"),
	auth:             counterVec("yucacl_auth", "Authentications with the builder, by outcome", "yucacl_outcome"),
	heartbeatTx:      counterVec("yucacl_heartbeat_tx", "ValidatorHeartBeats, by outcome", "yucacl_outcome"),
	heartbeatRx:      counter("yucacl_heartbeat_rx", "BuilderHeartBeats received"),
	pongTx:           counterVec("yucacl_pong_tx", "Pongs, by outcome", "yucacl_outcome"),
	configPoll:       counterVec("yucacl_config_poll", "GetBuilderConfig calls, by outcome", "yucacl_outcome"),
	healthyChange:    counterVec("yucacl_healthy_transition", "Times a builder became active with none active before (up), and none was active any more (down)", "yucacl_transition"),
	msgMalformed:     counter("yucacl_msg_malformed", "Scheduler responses with no known message, or over 8 batches"),
	leaderState:      counterVec("yucacl_leader_state", "LeaderStates, by what happened to them", "yucacl_leader_state"),
	batchMessageRx:   counter("yucacl_batch_message_rx", "Messages of batches received"),
	batchRx:          counterVec("yucacl_batch_rx", "Batches received, by what happened to them", "yucacl_batch_rx"),
	txnPublished:     counter("yucacl_txn_published", "Transactions of batches admitted for execution"),
	resultSent:       counterVec("yucacl_result_sent", "Batch results sent, by kind", "yucacl_result"),
	resultDropped:    counterVec("yucacl_result_dropped", "Batch results dropped, by why", "yucacl_result_drop"),
	resultMessage:    counterVec("yucacl_result_message", "Messages of results, by outcome", "yucacl_outcome"),
	slotsOwned:       counterVec("yucacl_leader_slot", "Leader slots, by whether the builder owned them", "yucacl_slot_owner"),
	maxParallel: promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "yucacl_slot_max_parallel",
		Help:    "Most batches a builder slot executed at once",
		Buckets: prometheus.LinearBuckets(1, 1, 16),
	}),

	bundleTile:           gauge("yucacl_bundle_tile", "1 while Block Engine bundles are copied to the builder"),
	blockBuilderReported: gauge("yucacl_block_builder_reported", "1 once the Block Engine reported the block builder the tip crank names; until then no builder takes the block"),
	bundleStreamOpened:   counterVec("yucacl_bundle_stream_opened", "ForwardBundles streams opened, by stream", "yucacl_bundle_stream"),
	bundleStreamEnded:    counterVec("yucacl_bundle_stream_ended", "ForwardBundles streams that ended, by stream", "yucacl_bundle_stream"),
	bundleSent:           counterVec("yucacl_bundle_sent", "Block Engine bundles written to a ForwardBundles stream, by stream", "yucacl_bundle_stream"),
	bundleStreamFull:     counterVec("yucacl_bundle_stream_full", "Bundles that found a ForwardBundles stream full, by stream", "yucacl_bundle_stream"),
	bundleDropped:        counterVec("yucacl_bundle_dropped", "Block Engine bundles not forwarded to the builder, by why", "yucacl_bundle_drop"),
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
