package node

import (
	"context"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/jito"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/yuca"
	solana "github.com/gagliardetto/solana-go"
	"github.com/spf13/pflag"
)

// yucaSettings is the validated [yuca] section.
type yucaSettings struct {
	enabled bool
	// builders are the primary and, if set, the secondary, resolved to IPv4.
	builders      []yuca.Builder
	workers       int
	bundleStreams int
}

// registerYucaFlags adds a flag for each [yuca] key.
func registerYucaFlags(flags *pflag.FlagSet) {
	flags.Bool("yuca-enabled", false, "Let a Yuca block builder build leader slots (validator mode)")
	flags.String("yuca-builder", "", "Yuca builder gRPC address, host:port, plaintext: the primary")
	flags.String("yuca-secondary-builder", "", "Second Yuca builder gRPC address, host:port, plaintext; builds when the primary does not")
	flags.Int64("yuca-num-workers", 8, "Threads executing builder batches that do not conflict in parallel")
	flags.Int64("yuca-bundle-streams", 1, "ForwardBundles streams carrying Block Engine bundles to the builder (1-4)")
}

// loadYucaSettings reads [yuca]. Yuca is off unless enabled, and then every
// key it needs must be valid.
func loadYucaSettings(get optionGetters) (yucaSettings, error) {
	s := yucaSettings{enabled: get.getBool("yuca-enabled", "yuca.enabled")}
	if !s.enabled {
		return s, nil
	}
	primary := get.getString("yuca-builder", "yuca.builder")
	if primary == "" {
		return s, fmt.Errorf("yuca.builder: required when yuca.enabled=true")
	}
	b, err := yuca.ParseBuilder(primary)
	if err != nil {
		return s, fmt.Errorf("yuca.builder: %w", err)
	}
	s.builders = []yuca.Builder{b}
	if secondary := get.getString("yuca-secondary-builder", "yuca.secondary_builder"); secondary != "" {
		b, err := yuca.ParseBuilder(secondary)
		if err != nil {
			return s, fmt.Errorf("yuca.secondary_builder: %w", err)
		}
		s.builders = append(s.builders, b)
	}
	if err := yuca.CheckBuilders(s.builders); err != nil {
		return s, fmt.Errorf("yuca.secondary_builder: %w", err)
	}
	workers := get.getInt64("yuca-num-workers", "yuca.num_workers")
	if workers < 1 || workers > 64 {
		return s, fmt.Errorf("yuca.num_workers must be between 1 and 64, got %d", workers)
	}
	s.workers = int(workers)
	streams := get.getInt64("yuca-bundle-streams", "yuca.bundle_streams")
	if streams < 1 || streams > yuca.MaxBundleStreams {
		return s, fmt.Errorf("yuca.bundle_streams must be between 1 and %d, got %d", yuca.MaxBundleStreams, streams)
	}
	s.bundleStreams = int(streams)
	return s, nil
}

// startYuca runs the Yuca client until the returned stop function, which
// waits for it to finish. The client must be given to the leader loop as its
// hooks with GateTPU set, and to the admin RPC. Without Jito the builder
// never builds: no Block Engine reports the block builder its tip crank
// names, and tipPaymentProgram is the zero key.
func startYuca(ctx context.Context, s yucaSettings, holder *identity.Holder, gossipClient harmonic.TPUAdvertiser,
	localTPU gossip.TPUSockets, shreds yuca.ShredReceivers, txV1Enabled func() bool,
	jitoService *jito.Service, tipPaymentProgram solana.PublicKey, bundles <-chan *bundlepb.BundleUuid,
) (*yuca.Client, func()) {
	cfg := yuca.Config{
		Builders:          s.builders,
		Identity:          holder,
		TxV1Enabled:       txV1Enabled,
		TipPaymentProgram: tipPaymentProgram,
		Workers:           s.workers,
		Gossip:            gossipClient,
		LocalTPU:          localTPU,
		Shreds:            shreds,
		Bundles:           bundles,
		BundleStreams:     s.bundleStreams,
	}
	if jitoService != nil {
		// The Block Engine reports the fee info; the stage cranks and runs
		// the bundles.
		cfg.Jito = struct {
			*jito.BlockEngine
			*jito.Stage
		}{jitoService.BlockEngine(), jitoService.Stage()}
	} else {
		mlog.Log.Warnf("Yuca enabled without [jito]: no Block Engine reports a block builder, so the builder never builds a slot")
	}
	client := yuca.NewClient(cfg)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	mlog.Log.Infof("Yuca enabled: builders %v, workers %d, bundle streams %d", s.builders, s.workers, s.bundleStreams)
	return client, func() {
		cancel()
		<-done
	}
}
