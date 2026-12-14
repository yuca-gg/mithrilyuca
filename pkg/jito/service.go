package jito

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/gagliardetto/solana-go"
)

var errNoFeeInfo = errors.New("no block builder from the Block Engine")

// Config configures a Service.
type Config struct {
	BlockEngine        harmonic.Endpoint
	InsecureSkipVerify bool
	// Tips configures the tip crank. Its Identity also authenticates the
	// session.
	Tips harmonic.TipConfig
	// TPU takes the Block Engine's packets.
	TPU         harmonic.PacketSink
	TxV1Enabled sigverify.TxV1Enabled
	// Tee, if set, gets a copy of every Block Engine bundle, for a Yuca
	// builder.
	Tee chan<- *bundlepb.BundleUuid
	// Dialer replaces the TCP dialer, for tests.
	Dialer func(ctx context.Context, addr string) (net.Conn, error)
}

// Service runs a validator's Jito integration: the Block Engine session and
// the bundle stage. Block Engine failures never stop the validator; its
// leader slots are then built from the TPU alone.
type Service struct {
	blockEngine *BlockEngine
	stage       *Stage
}

func NewService(cfg Config) (*Service, error) {
	if cfg.TPU == nil {
		return nil, errors.New("jito service needs the TPU")
	}
	crank, err := harmonic.NewTipCrank(cfg.Tips)
	if err != nil {
		return nil, err
	}
	s := &Service{}
	s.stage = NewStage(StageConfig{
		Crank:             s.crankBuilder(crank),
		TipPaymentProgram: cfg.Tips.TipPaymentProgram,
		TxV1Enabled:       cfg.TxV1Enabled,
	})
	s.blockEngine = NewBlockEngine(BlockEngineConfig{
		Endpoint:           cfg.BlockEngine,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
		Identity:           cfg.Tips.Identity,
		Packets:            cfg.TPU,
		Bundles:            s.stage.Add,
		Tee:                cfg.Tee,
		Dialer:             cfg.Dialer,
	})
	return s, nil
}

// crankBuilder builds jito-solana's crank with the block builder the Block
// Engine last reported. Without one there is no crank, so no bundle runs.
func (s *Service) crankBuilder(crank *harmonic.TipCrank) harmonic.CrankBuilder {
	return func(bank *blockprod.WorkingBank) ([]*solana.Transaction, error) {
		fee, ok := s.blockEngine.FeeInfo()
		if !ok {
			return nil, errNoFeeInfo
		}
		return crank.Build(bank, fee, "")
	}
}

// BlockEngine is the Block Engine session.
func (s *Service) BlockEngine() *BlockEngine { return s.blockEngine }

// Stage is the bundle stage.
func (s *Service) Stage() *Stage { return s.stage }

// Run runs the session and the stage until ctx ends.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { s.stage.Run(ctx) })
	wg.Go(func() { s.blockEngine.Run(ctx) })
	wg.Wait()
}

// Hooks is the leader loop's LeaderHooks when no builder builds the slots:
// every leader slot opens its TPU and runs the stage's bundles beside it.
func (s *Service) Hooks() blockprod.LeaderHooks {
	return hooks{stage: s.stage}
}

type hooks struct {
	stage *Stage
}

func (h hooks) SlotStarted(info blockprod.LeaderSlotInfo) {
	info.Bank.AllowTPU()
	h.stage.Open(info.Bank)
}

func (h hooks) SlotEnding(slot uint64) { h.stage.Close(slot) }

func (h hooks) SlotAborted(slot uint64, _ string) { h.stage.Close(slot) }
